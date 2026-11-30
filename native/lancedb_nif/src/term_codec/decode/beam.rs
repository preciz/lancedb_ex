//! BEAM term inspection, list/map iteration, and UTF-8 atom helpers.
use crate::error::Failure;
use crate::term_codec as atoms;
use rustler::{
    types::{atom::nil, list::ListIterator, map::MapIterator, tuple::get_tuple},
    Binary, Term,
};
use std::collections::HashSet;

#[inline]
pub(super) fn is_active(active: Option<&[bool]>, row: usize) -> bool {
    active.is_none_or(|mask| mask[row])
}

#[inline]
pub(super) fn is_nil(term: Term<'_>) -> bool {
    term.is_atom() && nil() == term
}

pub(super) fn require_nullable(nullable: bool, row: usize) -> Result<(), Failure> {
    if nullable {
        Ok(())
    } else {
        Err(format!("Row {row}: Required values cannot be null").into())
    }
}

pub(super) fn decode_packed_vector<'a>(term: Term<'a>) -> Result<Option<&'a [u8]>, Failure> {
    if !term.is_tuple() {
        return Ok(None);
    }
    let elems = get_tuple(term).map_err(|_| "Expected {:binary, bytes} packed vector tuple")?;
    if elems.len() == 2 && elems[0].is_atom() && atoms::binary() == elems[0] && elems[1].is_binary()
    {
        let bin: Binary<'a> = elems[1]
            .decode()
            .map_err(|_| "Expected packed vector binary")?;
        return Ok(Some(bin.as_slice()));
    }
    Err("Expected vector list or {:binary, bytes} tuple".into())
}

pub(super) fn proper_list<'a>(term: Term<'a>, message: &str) -> Result<Vec<Term<'a>>, Failure> {
    if term.is_empty_list() {
        return Ok(Vec::new());
    }
    // Check proper-list length before iterating: Rustler's ListIterator panics on improper lists.
    let len = term.list_length().map_err(|_| message)?;
    let iter: ListIterator<'a> = term.decode().map_err(|_| message)?;
    let mut out = Vec::with_capacity(len);
    out.extend(iter);
    Ok(out)
}

pub(super) fn is_struct_key(key: Term<'_>) -> bool {
    key.is_atom() && atoms::__struct__() == key
}

pub(super) fn is_elixir_struct(term: Term<'_>, expected: rustler::Atom) -> bool {
    term.is_map()
        && term
            .map_get(atoms::__struct__())
            .is_ok_and(|name| name.is_atom() && expected == name)
}

pub(super) fn map_get_required<'a>(
    term: Term<'a>,
    key: rustler::Atom,
) -> Result<Term<'a>, Failure> {
    term.map_get(key)
        .map_err(|_| "Missing required struct field".into())
}

pub(super) fn check_iso_calendar(term: Term<'_>) -> Result<(), Failure> {
    let cal = map_get_required(term, atoms::calendar())?;
    if cal.is_atom() && atoms::elixir_calendar_iso() == cal {
        Ok(())
    } else {
        Err("Only Calendar.ISO temporal structs are supported".into())
    }
}

pub(super) fn decode_microsecond_tuple(term: Term<'_>) -> Result<i64, Failure> {
    let elems = get_tuple(term).map_err(|_| "Invalid microsecond field")?;
    if elems.len() != 2 {
        return Err("Invalid microsecond field".into());
    }
    let us: i64 = elems[0].decode().map_err(|_| "Invalid microsecond value")?;
    let precision: i64 = elems[1]
        .decode()
        .map_err(|_| "Invalid microsecond precision")?;
    if !(0..1_000_000).contains(&us) || !(0..=6).contains(&precision) {
        return Err("Microsecond out of range".into());
    }
    Ok(us)
}

pub(super) fn map_key_string(key: Term<'_>) -> Result<String, Failure> {
    if key.is_binary() {
        let bin: Binary<'_> = key.decode().map_err(|_| "Invalid map key")?;
        std::str::from_utf8(bin.as_slice())
            .map(ToOwned::to_owned)
            .map_err(|_| "Row keys must be valid UTF-8 strings or atoms".into())
    } else if key.is_atom() {
        decode_atom_string(key)
    } else {
        Err("Row keys must be strings or atoms".into())
    }
}

fn decode_atom_string(key: Term<'_>) -> Result<String, Failure> {
    if let Ok(name) = key.atom_to_string() {
        return Ok(name);
    }
    // Under NIF ABI 2.15, Rustler's atom_to_string decodes Latin-1 only.
    // Fall back to ETF serialization, which preserves full UTF-8 atom names.
    let bin = key.to_binary();
    decode_etf_atom(bin.as_slice())
        .ok_or_else(|| "Row keys must be valid UTF-8 strings or atoms".into())
}

fn decode_etf_atom(bytes: &[u8]) -> Option<String> {
    if bytes.first().copied()? != 131 {
        return None;
    }
    match bytes.get(1).copied()? {
        // SMALL_ATOM_UTF8_EXT: [131, 119, len: u8, utf8...]
        119 => {
            let len = usize::from(*bytes.get(2)?);
            let slice = bytes.get(3..3 + len)?;
            (bytes.len() == 3 + len)
                .then(|| std::str::from_utf8(slice).ok().map(ToOwned::to_owned))
                .flatten()
        }
        // ATOM_UTF8_EXT: [131, 118, len: u16be, utf8...]
        118 => {
            let len = usize::from(u16::from_be_bytes([*bytes.get(2)?, *bytes.get(3)?]));
            let slice = bytes.get(4..4 + len)?;
            (bytes.len() == 4 + len)
                .then(|| std::str::from_utf8(slice).ok().map(ToOwned::to_owned))
                .flatten()
        }
        _ => None,
    }
}

pub(super) fn plain_map_entries<'a>(
    term: Term<'a>,
    message: &str,
) -> Result<Vec<(String, Term<'a>)>, Failure> {
    if !term.is_map() {
        return Err(message.into());
    }
    let iter = MapIterator::new(term).ok_or(message)?;
    let mut seen = HashSet::new();
    let mut entries = Vec::new();
    for (key, val) in iter {
        if is_struct_key(key) {
            return Err(message.into());
        }
        let name = map_key_string(key)?;
        if !seen.insert(name.clone()) {
            return Err("Duplicate row keys".into());
        }
        entries.push((name, val));
    }
    Ok(entries)
}

#[cfg(test)]
mod tests {
    use super::decode_etf_atom;

    #[test]
    fn decode_etf_atom_supports_small_and_wide_utf8_atoms() {
        // SMALL_ATOM_UTF8_EXT (119): "雪" (3 UTF-8 bytes)
        let small = [131, 119, 3, 0xE9, 0x9B, 0xAA];
        assert_eq!(decode_etf_atom(&small).as_deref(), Some("雪"));

        // ATOM_UTF8_EXT (118): 260-byte UTF-8 atom
        let long_name = "雪".repeat(90);
        let mut wide = vec![131, 118];
        wide.extend_from_slice(&(long_name.len() as u16).to_be_bytes());
        wide.extend_from_slice(long_name.as_bytes());
        assert_eq!(decode_etf_atom(&wide), Some(long_name));

        // Rejects truncated or invalid UTF-8 payloads
        assert_eq!(decode_etf_atom(&[131, 119, 2, 0xFF, 0xFE]), None);
        assert_eq!(decode_etf_atom(&[131, 119, 5, b'a']), None);
    }
}
