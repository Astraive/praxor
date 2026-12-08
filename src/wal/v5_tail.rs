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
    Feasibility::Undecided
}

#[cfg(test)]
mod tests;
