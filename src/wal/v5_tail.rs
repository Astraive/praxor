//! Read-only classification of a synthetic v5 WAL image. No result from this
//! module grants a writer, truncation, record effect, or provenance authority.

use super::v5_frame::{
    FrameContext, FrameError, FrameKind, H64Inspection, UntrustedH64, decode_complete_frame,
    inspect_h64_prefix,
};
use super::v5_header::{H80Descriptor, decode_h80};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum InstalledWalState {
    Active,
    Sealed,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum TailInspection {
    Complete {
        complete_frames: usize,
        last_sequence: u64,
    },
    // This has no repair authority. It is intentionally distinct from an
    // existentially proven canonical terminal prefix.
    IncompleteUnclassified,
    EligibleTerminalPrefix {
        complete_frames: usize,
        prefix_len: usize,
    },
    Corrupt,
    Unsupported,
}

const H80_LEN: usize = 80;
const MAX_IMAGE_LEN: usize = 134_217_728;
const MAX_FRAME_VISITS: usize = 1_000_000;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Feasibility {
    Feasible,
    Impossible,
    Undecided,
}

fn control_len(kind: FrameKind) -> u32 {
    match kind {
        FrameKind::User => 0,
        FrameKind::Record => 88,
        FrameKind::CatalogBootstrap => 120,
        FrameKind::CatalogCreate => 64,
    }
}

/// Whether at least one valid typed control exists for this kind/sequence.
/// Seq-1 bootstrap controls and seq>1 record kinds 2..=6 are constructible;
/// CatalogBootstrap requires sequence 1 and CatalogCreate requires a
/// `prior_revision >= 1` strictly below `new_revision == sequence`.
fn control_exists(kind: FrameKind, sequence: u64) -> bool {
    match kind {
        FrameKind::User => true,
        FrameKind::Record => true,
        FrameKind::CatalogBootstrap => sequence == 1,
        FrameKind::CatalogCreate => sequence > 1,
    }
}

/// Inspect a synthetic installed WAL image under a separately supplied
/// descriptor and retained-history watermark. The implementation must check
/// H80, every complete frame and the final suffix before returning eligibility.
/// Dynamic row and owner validation remain separate responsibilities.
pub(crate) fn inspect_installed_v5_wal(
    image: &[u8],
    descriptor: &H80Descriptor<'_>,
    state: InstalledWalState,
    required_sequence_through: u64,
) -> TailInspection {
    if image.len() > MAX_IMAGE_LEN {
        return TailInspection::Unsupported;
    }
    if image.len() < H80_LEN {
        return TailInspection::Corrupt;
    }
    let Ok(header) = decode_h80(&image[..H80_LEN], descriptor) else {
        return TailInspection::Corrupt;
    };

    let mut offset = H80_LEN;
    let mut complete_frames: usize = 0;
    let mut last_sequence = header.start_after_sequence;
    let mut previous_hash = header.header_digest;
    let mut expected_sequence = match header.start_after_sequence.checked_add(1) {
        Some(sequence) if sequence != 0 => sequence,
        _ => {
            // No successor sequence exists; only a clean EOF can be complete.
            return if offset == image.len() && required_sequence_through <= last_sequence {
                TailInspection::Complete {
                    complete_frames,
                    last_sequence,
                }
            } else {
                TailInspection::Corrupt
            };
        }
    };

    while offset < image.len() {
        if complete_frames >= MAX_FRAME_VISITS {
            return TailInspection::Unsupported;
        }
        let suffix = &image[offset..];
        let context = FrameContext {
            header_digest: header.header_digest,
            previous_hash,
            expected_sequence,
            database_id: header.database_id,
        };

        if suffix.len() >= 64 {
            match inspect_h64_prefix(&suffix[..64], &context) {
                Ok(H64Inspection::Complete(untrusted)) => {
                    let total_len = untrusted.total_len as usize;
                    if suffix.len() >= total_len {
                        match decode_complete_frame(&suffix[..total_len], &context) {
                            Ok(frame) => {
                                previous_hash = frame.trailer;
                                last_sequence = expected_sequence;
                                complete_frames += 1;
                                offset += total_len;
                                match expected_sequence.checked_add(1) {
                                    Some(next) if next != 0 => expected_sequence = next,
                                    _ => {
                                        return if offset == image.len()
                                            && required_sequence_through <= last_sequence
                                        {
                                            TailInspection::Complete {
                                                complete_frames,
                                                last_sequence,
                                            }
                                        } else {
                                            TailInspection::Corrupt
                                        };
                                    }
                                }
                                continue;
                            }
                            Err(FrameError::Corrupt | FrameError::Unsupported) => {
                                return TailInspection::Corrupt;
                            }
                        }
                    }
                    return classify_proper_suffix(
                        suffix,
                        &context,
                        Some(untrusted),
                        state,
                        complete_frames,
                        last_sequence,
                        required_sequence_through,
                    );
                }
                Ok(H64Inspection::IncompleteUnclassified) | Err(_) => {
                    return TailInspection::Corrupt;
                }
            }
        }
        return classify_proper_suffix(
            suffix,
            &context,
            None,
            state,
            complete_frames,
            last_sequence,
            required_sequence_through,
        );
    }

    if required_sequence_through > last_sequence {
        return TailInspection::Corrupt;
    }
    TailInspection::Complete {
        complete_frames,
        last_sequence,
    }
}

fn classify_proper_suffix(
    suffix: &[u8],
    context: &FrameContext,
    header64: Option<UntrustedH64>,
    state: InstalledWalState,
    complete_frames: usize,
    last_sequence: u64,
    required_sequence_through: u64,
) -> TailInspection {
    // A required retained sequence cannot be hidden by a terminal prefix,
    // and sealed WALs have no tail allowance at all.
    if state == InstalledWalState::Sealed || required_sequence_through > last_sequence {
        return TailInspection::Corrupt;
    }
    match suffix_feasibility(suffix, context, header64) {
        Feasibility::Feasible => TailInspection::EligibleTerminalPrefix {
            complete_frames,
            prefix_len: suffix.len(),
        },
        Feasibility::Impossible => TailInspection::Corrupt,
        Feasibility::Undecided => TailInspection::Unsupported,
    }
}

const MAX_PAYLOAD_LEN: u64 = 67_108_864;
const MAX_KEY_LEN: u64 = 1_048_576;
const MAX_TRANSITIONS: usize = 1_048_576;

fn residue(bytes: &[u8]) -> (u128, u128) {
    let mut value: u128 = 0;
    for (index, byte) in bytes.iter().enumerate() {
        value |= u128::from(*byte) << (8 * index);
    }
    (value, 1_u128 << (8 * bytes.len()))
}

fn first_in_range(residue: u128, step: u128, lower: u128, upper: u128) -> Option<u128> {
    let first = if residue >= lower {
        residue
    } else {
        let steps = lower.div_ceil(step);
        residue.checked_add(steps.checked_mul(step)?)?
    };
    (first <= upper).then_some(first)
}

fn castagnoli_crc32c(bytes: &[u8]) -> u32 {
    let mut crc = !0_u32;
    for &byte in bytes {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            crc = (crc >> 1) ^ (0x82f6_3b78 & (0_u32.wrapping_sub(crc & 1)));
        }
    }
    !crc
}

fn read_u16(bytes: &[u8]) -> u16 {
    u16::from_le_bytes(bytes[..2].try_into().expect("fixed field width"))
}

fn read_u32(bytes: &[u8]) -> u32 {
    u32::from_le_bytes(bytes[..4].try_into().expect("fixed field width"))
}

fn read_u64(bytes: &[u8]) -> u64 {
    u64::from_le_bytes(bytes[..8].try_into().expect("fixed field width"))
}

fn span_matches(visible: &[u8], start: usize, fixed: &[u8]) -> bool {
    if visible.len() <= start {
        return true;
    }
    let take = (visible.len() - start).min(fixed.len());
    visible[start..start + take] == fixed[..take]
}

fn field_slice<'a>(visible: &'a [u8], start: usize, width: usize) -> &'a [u8] {
    if visible.len() <= start {
        return &[];
    }
    &visible[start..(visible.len()).min(start + width)]
}

/// Exists `a` in the prior-field residue class and `b = a + diff` in the new
/// field residue class, with checked u64 addition. Both moduli are powers of
/// 256, so the congruence modulo the smaller modulus plus the smallest
/// constructive candidate decides the pair exactly.
fn pair_diff_feasible(prior: &[u8], new: &[u8], diff: u64) -> bool {
    let (prior_residue, prior_step) = residue(prior);
    let (new_residue, new_step) = residue(new);
    let diff = u128::from(diff);
    let common = prior_step.min(new_step);
    if (prior_residue + diff) % common != new_residue % common {
        return false;
    }
    let candidate = if new_step >= prior_step {
        (new_residue + new_step - diff % new_step) % new_step
    } else {
        prior_residue
    };
    candidate % prior_step == prior_residue % prior_step
        && candidate
            .checked_add(diff)
            .is_some_and(|sum| sum <= u128::from(u64::MAX))
}

fn control_identity_prefix(visible: &[u8], magic: &[u8; 4], database_id: &[u8; 16]) -> bool {
    span_matches(visible, 0, magic)
        && span_matches(visible, 4, &[1, 0])
        && span_matches(visible, 8, database_id)
        && database_id.iter().any(|&byte| byte != 0)
        && span_matches(visible, 24, &1_u64.to_le_bytes())
}

fn prr1_prefix_feasible(visible: &[u8], sequence: u64, database_id: &[u8; 16]) -> Feasibility {
    if !control_identity_prefix(visible, b"PRR1", database_id) || !span_matches(visible, 7, &[0]) {
        return Feasibility::Impossible;
    }
    if let Some(kind_byte) = visible.get(6) {
        if *kind_byte == 0 || *kind_byte > 6 {
            return Feasibility::Impossible;
        }
        if sequence == 1 && *kind_byte != 1 {
            return Feasibility::Impossible;
        }
        if sequence > 1 && *kind_byte == 1 {
            return Feasibility::Impossible;
        }
    }
    if sequence == 1 {
        // Bootstrap: every counter and count must be able to be zero.
        if visible.len() > 32 && visible[32..].iter().any(|&byte| byte != 0) {
            return Feasibility::Impossible;
        }
        return Feasibility::Feasible;
    }
    if visible.len() <= 32 {
        return Feasibility::Feasible;
    }
    if visible.len() >= 84 {
        let records = read_u32(&visible[80..84]);
        if let Some(kind_byte) = visible.get(6) {
            let consistent = match kind_byte {
                2 | 3 => records > 0,
                4 | 5 => records == 0,
                6 => records == 1,
                _ => false,
            };
            if !consistent {
                return Feasibility::Impossible;
            }
        }
    }
    // Joint seq>1 PRR arithmetic over partially visible counters is not
    // decided here; a fully visible control is checked exactly instead.
    Feasibility::Undecided
}

fn control_prefix_feasible(
    kind: FrameKind,
    sequence: u64,
    database_id: &[u8; 16],
    visible: &[u8],
) -> Feasibility {
    match kind {
        FrameKind::User => Feasibility::Feasible,
        FrameKind::Record => prr1_prefix_feasible(visible, sequence, database_id),
        FrameKind::CatalogBootstrap => {
            if sequence != 1
                || !control_identity_prefix(visible, b"PCB1", database_id)
                || !span_matches(visible, 6, &[0, 0])
            {
                return Feasibility::Impossible;
            }
            if visible.len() <= 32 {
                Feasibility::Feasible
            } else {
                prr1_prefix_feasible(&visible[32..], sequence, database_id)
            }
        }
        FrameKind::CatalogCreate => {
            if sequence <= 1
                || !control_identity_prefix(visible, b"PCC1", database_id)
                || !span_matches(visible, 6, &[0, 0])
            {
                return Feasibility::Impossible;
            }
            let prior_revision = field_slice(visible, 32, 8);
            let (prior_residue, prior_step) = residue(prior_revision);
            if first_in_range(prior_residue, prior_step, 1, u128::from(sequence - 1)).is_none() {
                return Feasibility::Impossible;
            }
            let new_revision = field_slice(visible, 48, 8);
            let (new_residue, new_step) = residue(new_revision);
            if u128::from(sequence) % new_step != new_residue {
                return Feasibility::Impossible;
            }
            if !pair_diff_feasible(field_slice(visible, 40, 8), field_slice(visible, 56, 8), 1) {
                return Feasibility::Impossible;
            }
            Feasibility::Feasible
        }
    }
}

fn control_identity(body: &[u8], magic: &[u8; 4], database_id: &[u8; 16]) -> bool {
    body.len() >= 32
        && body[..4] == magic[..]
        && body[4] == 1
        && body[5] == 0
        && body[8..24] == database_id[..]
        && database_id.iter().any(|&byte| byte != 0)
        && read_u64(&body[24..32]) == 1
}

fn valid_prr1(body: &[u8], sequence: u64, database_id: &[u8; 16]) -> bool {
    if body.len() != 88 || !control_identity(body, b"PRR1", database_id) || body[7] != 0 {
        return false;
    }
    let prior_rid = read_u64(&body[32..40]);
    let new_rid = read_u64(&body[40..48]);
    let prior_compat = read_u64(&body[48..56]);
    let new_compat = read_u64(&body[56..64]);
    let prior_append = read_u64(&body[64..72]);
    let new_append = read_u64(&body[72..80]);
    let records = read_u32(&body[80..84]);
    let logical = read_u32(&body[84..88]);
    match body[6] {
        1 => {
            sequence == 1
                && [
                    prior_rid,
                    new_rid,
                    prior_compat,
                    new_compat,
                    prior_append,
                    new_append,
                ]
                .iter()
                .all(|&value| value == 0)
                && records == 0
                && logical == 0
        }
        kind @ 2..=6 => {
            if sequence <= 1 || logical == 0 {
                return false;
            }
            let logical = u64::from(logical);
            if prior_compat.checked_add(logical) != Some(new_compat)
                || prior_append.checked_add(logical) != Some(new_append)
            {
                return false;
            }
            match kind {
                2 => {
                    records > 0
                        && logical >= u64::from(records)
                        && prior_rid.checked_add(u64::from(records)) == Some(new_rid)
                }
                3 => records > 0 && logical == u64::from(records) && new_rid == prior_rid,
                4 | 5 => records == 0 && logical == 1 && new_rid == prior_rid,
                6 => records == 1 && logical >= 2 && new_rid == prior_rid,
                _ => false,
            }
        }
        _ => false,
    }
}

fn valid_control_exact(
    kind: FrameKind,
    sequence: u64,
    database_id: &[u8; 16],
    body: &[u8],
) -> bool {
    match kind {
        FrameKind::User => body.is_empty(),
        FrameKind::Record => valid_prr1(body, sequence, database_id),
        FrameKind::CatalogBootstrap => {
            body.len() == 120
                && control_identity(body, b"PCB1", database_id)
                && body[6..8] == [0, 0]
                && sequence == 1
                && valid_prr1(&body[32..120], sequence, database_id)
        }
        FrameKind::CatalogCreate => {
            if body.len() != 64
                || !control_identity(body, b"PCC1", database_id)
                || body[6..8] != [0, 0]
            {
                return false;
            }
            let prior_revision = read_u64(&body[32..40]);
            let prior_count = read_u64(&body[40..48]);
            let new_revision = read_u64(&body[48..56]);
            let new_count = read_u64(&body[56..64]);
            prior_revision > 0
                && new_revision == sequence
                && new_revision > prior_revision
                && prior_count.checked_add(1) == Some(new_count)
        }
    }
}

/// Whether `visible` can be completed to exactly `total_len` bytes of valid
/// UTF-8 with no NUL. A trailing sequence that is incomplete in `visible`
/// must still fit within `total_len` and obey lead/second-byte ranges.
fn utf8_name_prefix_feasible(visible: &[u8], total_len: usize) -> bool {
    let mut index = 0;
    while index < visible.len() {
        let lead = visible[index];
        if lead == 0 {
            return false;
        }
        if lead < 0x80 {
            index += 1;
            continue;
        }
        let (need, minimum): (usize, u32) = match lead {
            0xc2..=0xdf => (2, 0x80),
            0xe0..=0xef => (3, 0x800),
            0xf0..=0xf4 => (4, 0x1_0000),
            _ => return false,
        };
        if index + need > total_len {
            return false;
        }
        let available = need.min(visible.len() - index);
        if available >= 2 {
            let second = visible[index + 1];
            let allowed = match lead {
                0xe0 => 0xa0..=0xbf,
                0xed => 0x80..=0x9f,
                0xf0 => 0x90..=0xbf,
                0xf4 => 0x80..=0x8f,
                _ => 0x80..=0xbf,
            };
            if !allowed.contains(&second) {
                return false;
            }
        }
        if visible[index + 1..index + available]
            .iter()
            .any(|byte| !(0x80..=0xbf).contains(byte))
        {
            return false;
        }
        if available < need {
            return true;
        }
        let mut codepoint = u32::from(lead & (0x7f >> need));
        for &byte in &visible[index + 1..index + need] {
            codepoint = (codepoint << 6) | u32::from(byte & 0x3f);
        }
        if codepoint < minimum || char::from_u32(codepoint).is_none() {
            return false;
        }
        index += need;
    }
    true
}

fn fits(payload_remaining: usize, minimum_needed: usize) -> Feasibility {
    if minimum_needed <= payload_remaining {
        Feasibility::Feasible
    } else {
        Feasibility::Impossible
    }
}

fn field_visible<'a>(payload: &'a [u8], pos: usize, width: usize) -> &'a [u8] {
    if pos >= payload.len() {
        return &[];
    }
    &payload[pos..(pos + width).min(payload.len())]
}

fn payload_feasibility(
    suffix: &[u8],
    context: &FrameContext,
    header: &UntrustedH64,
) -> Feasibility {
    if suffix.len() > MAX_TRANSITIONS {
        return Feasibility::Undecided;
    }
    let payload_len = header.payload_len as usize;
    let payload_visible_len = (suffix.len() - 64).min(payload_len);
    let payload = &suffix[64..64 + payload_visible_len];
    let payload_remaining_at = |pos: usize| payload_len - pos;
    let mut pos = 0_usize;

    // control_len:u32, exactly the kind-specific length.
    let expected_control = control_len(header.kind);
    let visible = field_visible(payload, pos, 4);
    if visible.len() < 4 {
        let (residue, step) = residue(visible);
        return if u128::from(expected_control) % step == residue {
            Feasibility::Feasible
        } else {
            Feasibility::Impossible
        };
    }
    if read_u32(visible) != expected_control {
        return Feasibility::Impossible;
    }
    pos += 4;
    if pos == payload.len() {
        return if control_exists(header.kind, header.sequence) {
            Feasibility::Feasible
        } else {
            Feasibility::Impossible
        };
    }

    let control_total = expected_control as usize;
    if control_total > 0 {
        let take = (payload.len() - pos).min(control_total);
        let control_visible = &payload[pos..pos + take];
        if take < control_total {
            return control_prefix_feasible(
                header.kind,
                header.sequence,
                &context.database_id,
                control_visible,
            );
        }
        if !valid_control_exact(
            header.kind,
            header.sequence,
            &context.database_id,
            control_visible,
        ) {
            return Feasibility::Impossible;
        }
        pos += control_total;
    }

    let count = header.ordinary_operations;
    for ordinal in 0..count {
        let last = ordinal + 1 == count;
        let ops_after = (count - ordinal - 1) as usize;
        // ordinal:u32, exactly the physical index.
        if pos == payload.len() {
            return fits(payload_remaining_at(pos), 20 + 20 * ops_after);
        }
        let visible = field_visible(payload, pos, 4);
        if visible.len() < 4 {
            let (residue, step) = residue(visible);
            if u128::from(ordinal) % step != residue {
                return Feasibility::Impossible;
            }
            return fits(
                payload_remaining_at(pos + visible.len()),
                (4 - visible.len()) + 16 + 20 * ops_after,
            );
        }
        if read_u32(visible) != ordinal {
            return Feasibility::Impossible;
        }
        pos += 4;
        // op_tag:u8, closed set 1..=4. The tag decides value/expiry presence.
        if pos == payload.len() {
            return fits(payload_remaining_at(pos), 17 + 20 * ops_after);
        }
        let tag = payload[pos];
        if !(1..=4).contains(&tag) {
            return Feasibility::Impossible;
        }
        pos += 1;
        let value_field = if tag != 2 { 4 } else { 0 };
        let expiry_field = if tag == 3 { 8 } else { 0 };
        let after_tag_minimum = 8 + 2 + 1 + 4 + value_field + expiry_field;
        if after_tag_minimum + 20 * ops_after > payload_remaining_at(pos) {
            return Feasibility::Impossible;
        }
        if pos == payload.len() {
            return fits(
                payload_remaining_at(pos),
                after_tag_minimum + 20 * ops_after,
            );
        }
        // cf_generation:u64, nonzero.
        let visible = field_visible(payload, pos, 8);
        if visible.len() < 8 {
            return fits(
                payload_remaining_at(pos + visible.len()),
                (8 - visible.len()) + 2 + 1 + 4 + value_field + expiry_field + 20 * ops_after,
            );
        }
        if read_u64(visible) == 0 {
            return Feasibility::Impossible;
        }
        pos += 8;
        // cf_len:u16 in 1..=255.
        if pos == payload.len() {
            return fits(
                payload_remaining_at(pos),
                2 + 1 + 4 + value_field + expiry_field + 20 * ops_after,
            );
        }
        let visible = field_visible(payload, pos, 2);
        if visible.len() < 2 {
            let (residue, step) = residue(visible);
            let Some(minimum_len) = first_in_range(residue, step, 1, 255) else {
                return Feasibility::Impossible;
            };
            return fits(
                payload_remaining_at(pos + visible.len()),
                (2 - visible.len())
                    + minimum_len as usize
                    + 4
                    + value_field
                    + expiry_field
                    + 20 * ops_after,
            );
        }
        let cf_len = usize::from(read_u16(visible));
        if !(1..=255).contains(&cf_len) {
            return Feasibility::Impossible;
        }
        pos += 2;
        if cf_len + 4 + value_field + expiry_field + 20 * ops_after > payload_remaining_at(pos) {
            return Feasibility::Impossible;
        }
        // cf name bytes: valid UTF-8, no NUL, exactly cf_len bytes.
        if pos == payload.len() {
            return fits(
                payload_remaining_at(pos),
                cf_len + 4 + value_field + expiry_field + 20 * ops_after,
            );
        }
        let name_take = (payload.len() - pos).min(cf_len);
        if !utf8_name_prefix_feasible(&payload[pos..pos + name_take], cf_len) {
            return Feasibility::Impossible;
        }
        if name_take < cf_len {
            return fits(
                payload_remaining_at(pos + name_take),
                (cf_len - name_take) + 4 + value_field + expiry_field + 20 * ops_after,
            );
        }
        pos += cf_len;
        // key_len:u32 in 0..=MAX_KEY_LEN, then key bytes.
        if pos == payload.len() {
            return fits(
                payload_remaining_at(pos),
                4 + value_field + expiry_field + 20 * ops_after,
            );
        }
        let visible = field_visible(payload, pos, 4);
        if visible.len() < 4 {
            let (residue, step) = residue(visible);
            let Some(minimum_len) = first_in_range(residue, step, 0, u128::from(MAX_KEY_LEN))
            else {
                return Feasibility::Impossible;
            };
            let rest = 4 - visible.len();
            if tag == 2 && last {
                let remaining = payload_remaining_at(pos + visible.len());
                if remaining < rest {
                    return Feasibility::Impossible;
                }
                let required = (remaining - rest) as u128;
                return if required % step == residue && required <= u128::from(MAX_KEY_LEN) {
                    Feasibility::Feasible
                } else {
                    Feasibility::Impossible
                };
            }
            return fits(
                payload_remaining_at(pos + visible.len()),
                rest + minimum_len as usize + value_field + expiry_field + 20 * ops_after,
            );
        }
        let key_len = read_u32(visible) as usize;
        if key_len as u64 > MAX_KEY_LEN {
            return Feasibility::Impossible;
        }
        pos += 4;
        let after_key_minimum = value_field + expiry_field + 20 * ops_after;
        if key_len + after_key_minimum > payload_remaining_at(pos) {
            return Feasibility::Impossible;
        }
        if tag == 2 && last && pos + key_len != payload_len {
            return Feasibility::Impossible;
        }
        if pos == payload.len() {
            return fits(payload_remaining_at(pos), key_len + after_key_minimum);
        }
        let key_take = (payload.len() - pos).min(key_len);
        if key_take < key_len {
            return fits(
                payload_remaining_at(pos + key_take),
                (key_len - key_take) + after_key_minimum,
            );
        }
        pos += key_len;
        // value_len + value for Put/PutWithExpiry/Merge; expiry for tag 3.
        if tag != 2 {
            if pos == payload.len() {
                return fits(payload_remaining_at(pos), 4 + expiry_field + 20 * ops_after);
            }
            let visible = field_visible(payload, pos, 4);
            if visible.len() < 4 {
                let (residue, step) = residue(visible);
                let Some(minimum_len) = first_in_range(residue, step, 0, MAX_PAYLOAD_LEN as u128)
                else {
                    return Feasibility::Impossible;
                };
                let rest = 4 - visible.len();
                if last {
                    let remaining = payload_remaining_at(pos + visible.len());
                    if remaining < rest + expiry_field {
                        return Feasibility::Impossible;
                    }
                    let required = (remaining - rest - expiry_field) as u128;
                    return if required % step == residue && required <= MAX_PAYLOAD_LEN as u128 {
                        Feasibility::Feasible
                    } else {
                        Feasibility::Impossible
                    };
                }
                return fits(
                    payload_remaining_at(pos + visible.len()),
                    rest + minimum_len as usize + expiry_field + 20 * ops_after,
                );
            }
            let value_len = read_u32(visible) as usize;
            if value_len as u64 > MAX_PAYLOAD_LEN {
                return Feasibility::Impossible;
            }
            pos += 4;
            if value_len + expiry_field + 20 * ops_after > payload_remaining_at(pos) {
                return Feasibility::Impossible;
            }
            if last && pos + value_len + expiry_field != payload_len {
                return Feasibility::Impossible;
            }
            if pos == payload.len() {
                return fits(
                    payload_remaining_at(pos),
                    value_len + expiry_field + 20 * ops_after,
                );
            }
            let value_take = (payload.len() - pos).min(value_len);
            if value_take < value_len {
                return fits(
                    payload_remaining_at(pos + value_take),
                    (value_len - value_take) + expiry_field + 20 * ops_after,
                );
            }
            pos += value_len;
        }
        if tag == 3 {
            if pos == payload.len() {
                return fits(payload_remaining_at(pos), 8 + 20 * ops_after);
            }
            let visible = field_visible(payload, pos, 8);
            if visible.len() < 8 {
                return fits(
                    payload_remaining_at(pos + visible.len()),
                    (8 - visible.len()) + 20 * ops_after,
                );
            }
            pos += 8;
        }
        if pos == payload.len() {
            if ops_after == 0 {
                if pos != payload_len {
                    return Feasibility::Impossible;
                }
                break;
            }
            return fits(payload_remaining_at(pos), 20 * ops_after);
        }
    }

    if pos != payload_len {
        return Feasibility::Impossible;
    }
    // CRC and trailer are fully determined once H64+payload are visible.
    let crc_at = 64 + payload_len;
    if suffix.len() > crc_at {
        let expected_crc = castagnoli_crc32c(&suffix[..crc_at]).to_le_bytes();
        let visible_crc = &suffix[crc_at..(suffix.len()).min(crc_at + 4)];
        if visible_crc != &expected_crc[..visible_crc.len()] {
            return Feasibility::Impossible;
        }
    }
    if suffix.len() > crc_at + 4 {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"praxor/wal-frame/v5");
        hasher.update(&context.header_digest);
        hasher.update(&context.previous_hash);
        hasher.update(&suffix[..crc_at + 4]);
        let trailer = hasher.finalize();
        let visible_trailer = &suffix[crc_at + 4..(suffix.len()).min(crc_at + 36)];
        if visible_trailer != &trailer.as_bytes()[..visible_trailer.len()] {
            return Feasibility::Impossible;
        }
    }
    Feasibility::Feasible
}

fn suffix_feasibility(
    suffix: &[u8],
    context: &FrameContext,
    header64: Option<UntrustedH64>,
) -> Feasibility {
    if suffix.len() < 64 {
        return match inspect_h64_prefix(suffix, context) {
            Ok(H64Inspection::IncompleteUnclassified) => Feasibility::Feasible,
            _ => Feasibility::Impossible,
        };
    }
    let Some(header) = header64 else {
        return Feasibility::Impossible;
    };
    if header.ordinary_operations == 0 && header.payload_len != 4 + control_len(header.kind) {
        return Feasibility::Impossible;
    }
    if suffix.len() == 64 {
        return if control_exists(header.kind, header.sequence) {
            Feasibility::Feasible
        } else {
            Feasibility::Impossible
        };
    }
    payload_feasibility(suffix, context, &header)
}

#[cfg(test)]
mod tests;
