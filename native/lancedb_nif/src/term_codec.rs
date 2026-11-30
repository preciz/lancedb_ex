//! Direct Arrow <-> BEAM term codecs without JSON text or hex-encoding round-trips.
pub(crate) mod decode;
pub(crate) mod encode;

pub(crate) use decode::{
    decode_columns, decode_packed_elements, decode_rows, decode_single_value, infer_rows,
};
pub(crate) use encode::{encode_columns, encode_rows, encode_rows_checked};

rustler::atoms! {
    __struct__,
    binary,
    value,
    uri,
    calendar,
    year,
    month,
    day,
    hour,
    minute,
    second,
    microsecond,
    utc_offset,
    std_offset,
    elixir_json = "Elixir.LanceDB.JSON",
    elixir_blob_ref = "Elixir.LanceDB.Blob.Reference",
    elixir_date = "Elixir.Date",
    elixir_time = "Elixir.Time",
    elixir_datetime = "Elixir.DateTime",
    elixir_naive_datetime = "Elixir.NaiveDateTime",
    elixir_calendar_iso = "Elixir.Calendar.ISO",
}
