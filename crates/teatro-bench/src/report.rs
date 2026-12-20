//! Plain-text tables for the harnesses that print what criterion does not.

use core::fmt::Write as _;

/// Lay out `rows` under `headers`, columns padded to the widest cell, the
/// first column left-aligned and the others right-aligned.
///
/// # Panics
///
/// When a row has a different number of cells than there are headers.
#[must_use]
pub fn table(headers: &[&str], rows: &[Vec<String>]) -> String {
    let mut widths: Vec<usize> = headers
        .iter()
        .map(|header| header.chars().count())
        .collect();
    for row in rows {
        assert_eq!(row.len(), headers.len(), "a row does not fit the headers");
        for (width, cell) in widths.iter_mut().zip(row) {
            *width = (*width).max(cell.chars().count());
        }
    }
    let line = |cells: &mut dyn Iterator<Item = &str>| {
        let mut line = String::new();
        for (column, (cell, width)) in cells.zip(&widths).enumerate() {
            if column > 0 {
                line.push_str("  ");
            }
            if column == 0 {
                write!(line, "{cell:<width$}").unwrap();
            } else {
                write!(line, "{cell:>width$}").unwrap();
            }
        }
        line
    };
    let mut out = line(&mut headers.iter().copied());
    out.push('\n');
    out.push_str(&"-".repeat(widths.iter().sum::<usize>() + 2 * (widths.len() - 1)));
    for row in rows {
        out.push('\n');
        out.push_str(&line(&mut row.iter().map(String::as_str)));
    }
    out
}
