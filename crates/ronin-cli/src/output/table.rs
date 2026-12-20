//! Tables in the reference's layout (`docs/protocol/cli.md`, "Tables";
//! CLI core plan Q4: ronin's own layout code, no table library).

use std::fmt::Write as _;

/// What a table prints for an empty Node ID or node Class
/// (`cli-lists/eval-list`, `node-status`).
pub const NONE: &str = "<none>";

/// The first row is the header. Cells are left-aligned and padded to their
/// column's widest cell plus two spaces; the last cell of a row is not
/// padded; every row ends with a newline.
#[must_use]
pub fn columns(rows: &[Vec<String>]) -> String {
    let mut widths: Vec<usize> = Vec::new();
    for row in rows {
        for (i, cell) in row.iter().enumerate() {
            let w = cell.chars().count();
            match widths.get_mut(i) {
                Some(max) => *max = (*max).max(w),
                None => widths.push(w),
            }
        }
    }
    let mut out = String::new();
    for row in rows {
        for (i, (cell, w)) in row.iter().zip(&widths).enumerate() {
            if i + 1 == row.len() {
                out.push_str(cell);
            } else {
                let _ = write!(out, "{cell:<width$}", width = w + 2);
            }
        }
        out.push('\n');
    }
    out
}

/// An ID as a table shows it: its first 8 characters, or all of it with
/// `-verbose` (`cli-lists/eval-list-verbose`).
#[must_use]
pub fn short_id(id: &str, verbose: bool) -> &str {
    if verbose {
        id
    } else {
        id.get(..8).unwrap_or(id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::output::recorded;

    fn row(cells: &[&str]) -> Vec<String> {
        cells.iter().map(|c| (*c).to_owned()).collect()
    }

    // req: CLI-003 (tables: column layout as recorded, cli-lists/eval-list)
    #[test]
    fn columns_pad_to_widest_plus_two() {
        let (a, b) = (
            "aaaaaaaa-0000-0000-0000-000000000000",
            "bbbbbbbb-0000-0000-0000-000000000000",
        );
        let table = columns(&[
            row(&[
                "ID",
                "Priority",
                "Triggered By",
                "Job ID",
                "Namespace",
                "Node ID",
                "Status",
                "Placement Failures",
            ]),
            row(&[
                short_id(b, false),
                "50",
                "job-register",
                "a&b<c",
                "default",
                NONE,
                "complete",
                "false",
            ]),
            row(&[
                short_id(a, false),
                "50",
                "job-register",
                "web",
                "default",
                NONE,
                "complete",
                "false",
            ]),
        ]);
        // The recording masks the 8-character IDs as 7-character tokens.
        let want = recorded::step("cli-lists", "eval-list")["stdout"]
            .as_str()
            .unwrap()
            .replace("<id8:4>", &b[..8])
            .replace("<id8:3>", &a[..8]);
        assert_eq!(table, want);
        assert_eq!(columns(&[]), "");
        assert_eq!(columns(&[row(&["x"]), row(&["yy"])]), "x\nyy\n");
    }

    // req: CLI-003 (short IDs, -verbose prints them whole)
    #[test]
    fn short_ids_are_eight_characters() {
        assert_eq!(short_id("0123456789", false), "01234567");
        assert_eq!(short_id("0123456789", true), "0123456789");
        assert_eq!(short_id("0123", false), "0123");
    }
}
