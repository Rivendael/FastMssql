use crate::py_parameters::Parameters;
use crate::type_mapping;
use chrono::{DateTime, Duration, FixedOffset, NaiveDate, NaiveDateTime, NaiveTime};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyFloat, PyInt, PyList, PyString};
use pyo3::types::{PyDate, PyDateTime};
use smallvec::SmallVec;

#[derive(Debug, Clone)]
pub enum FastParameter {
    Null(TypedNull),
    Bool(bool),
    I64(i64),
    F64(f64),
    String(String),
    Bytes(Vec<u8>),
    Date(NaiveDate),
    DateTime(NaiveDateTime),
    DateTimeOffset(DateTime<FixedOffset>),
}

impl tiberius::ToSql for FastParameter {
    fn to_sql(&self) -> tiberius::ColumnData<'_> {
        match self {
            FastParameter::Null(t) => t.to_sql(),
            FastParameter::Bool(b) => b.to_sql(),
            FastParameter::I64(i) => i.to_sql(),
            FastParameter::F64(f) => f.to_sql(),
            FastParameter::String(s) => s.to_sql(),
            FastParameter::Bytes(b) => b.to_sql(),
            FastParameter::Date(d) => d.to_sql(),
            FastParameter::DateTime(dt) => dt.to_sql(),
            FastParameter::DateTimeOffset(dt) => dt.to_sql(),
        }
    }
}

pub fn python_to_fast_parameter(obj: &Bound<PyAny>) -> PyResult<FastParameter> {
    if obj.is_none() {
        return Ok(FastParameter::Null(TypedNull::U8));
    }

    // Typed nulls
    if let Ok(tn) = obj.extract::<TypedNull>() {
        return Ok(FastParameter::Null(tn))
    }

    if let Ok(py_i) = obj.cast::<PyInt>() {
        return py_i
            .extract::<i64>()
            .map(FastParameter::I64)
            .map_err(|_| PyValueError::new_err("Int too large"));
    }
    if let Ok(py_s) = obj.cast::<PyString>() {
        let s = py_s.to_str()
            .map_err(|_| PyValueError::new_err("String parameter contains invalid UTF-8"))?;
        return Ok(FastParameter::String(s.to_owned()));
    }
    if let Ok(py_f) = obj.cast::<PyFloat>() {
        return Ok(FastParameter::F64(py_f.value()));
    }
    if let Ok(py_b) = obj.cast::<PyBool>() {
        return Ok(FastParameter::Bool(py_b.is_true()));
    }
    if let Ok(py_by) = obj.cast::<PyBytes>() {
        return Ok(FastParameter::Bytes(py_by.as_bytes().to_vec()));
    }
    if let Ok(py_dt) = obj.cast::<PyDateTime>() {
        let local = NaiveDateTime::new(
            py_dt.extract::<NaiveDate>()?,
            NaiveTime::from_hms_micro_opt(
                py_dt.getattr("hour")?.extract()?,
                py_dt.getattr("minute")?.extract()?,
                py_dt.getattr("second")?.extract()?,
                py_dt.getattr("microsecond")?.extract()?,
            )
            .ok_or_else(|| PyValueError::new_err("Invalid time"))?,
        );

        let utc_offset = py_dt.call_method0("utcoffset")?;
        if utc_offset.is_none() {
            return Ok(FastParameter::DateTime(local));
        }

        let utc_offset = utc_offset.extract::<Duration>()?;
        let offset_secs = utc_offset.num_seconds();
        if utc_offset.subsec_nanos() != 0
            || offset_secs % 60 != 0
            || !(-14 * 60 * 60..=14 * 60 * 60).contains(&offset_secs)
        {
            return Err(PyValueError::new_err(
                "Timezone offset must be within SQL Server's -14:00 to +14:00 range and have whole-minute precision",
            ));
        }

        let offset = FixedOffset::east_opt(offset_secs as i32)
            .ok_or_else(|| PyValueError::new_err("Invalid timezone offset"))?;

        // Tiberius writes `naive_utc()` as the TDS local datetime component.
        let aware = DateTime::<FixedOffset>::from_naive_utc_and_offset(local, offset);
        return Ok(FastParameter::DateTimeOffset(aware));
    }

    if let Ok(py_date) = obj.cast::<PyDate>() {
        return Ok(FastParameter::Date(py_date.extract::<NaiveDate>()?));
    }

    // Fallback for custom types
    if let Ok(i) = obj.extract::<i64>() {
        Ok(FastParameter::I64(i))
    } else {
        Err(PyValueError::new_err(format!(
            "Unsupported type: {}",
            obj.get_type().name()?
        )))
    }
}

/// Convert a `&[FastParameter]` into a `SmallVec` of `&dyn tiberius::ToSql` fat-pointer
/// references for passing directly to tiberius `query`/`execute` methods.
///
/// Performance characteristics:
/// - ≤16 parameters → zero heap allocation (entire buffer on the stack)
/// - >16 parameters → exactly one heap allocation
///
/// Buffer reuse across async call boundaries is architecturally impossible in safe Rust
/// because the references borrow from per-call locals. This helper centralises the
/// conversion so the pattern is implemented once and used consistently everywhere.
#[inline]
pub fn params_as_sql_refs(params: &[FastParameter]) -> SmallVec<[&dyn tiberius::ToSql; 16]> {
    // slice::iter() provides an ExactSizeIterator, so SmallVec's FromIterator impl
    // can honour the size hint and stay on the stack for ≤16 elements.
    params.iter().map(|p| p as &dyn tiberius::ToSql).collect()
}

pub fn convert_parameters_to_fast(
    parameters: Option<&Bound<PyAny>>,
    py: Python,
) -> PyResult<SmallVec<[FastParameter; 16]>> {
    if let Some(params) = parameters {
        if let Ok(params_obj) = params.extract::<Py<Parameters>>() {
            let list = params_obj.bind(py).call_method0("to_list")?;
            python_params_to_fast_parameters(list.cast::<PyList>()?)
        } else if let Ok(list) = params.cast::<PyList>() {
            python_params_to_fast_parameters(list)
        } else {
            Err(PyValueError::new_err("Must be list or Parameters object"))
        }
    } else {
        Ok(SmallVec::new())
    }
}

fn python_params_to_fast_parameters(
    params: &Bound<PyList>,
) -> PyResult<SmallVec<[FastParameter; 16]>> {
    let len = params.len();

    // SQL Server has a hard limit of 2,100 parameters per query
    if len > 2100 {
        return Err(PyValueError::new_err(format!(
            "Too many parameters: {} provided, but SQL Server supports maximum 2,100 parameters",
            len
        )));
    }

    // SmallVec optimization:
    // - 0-16 parameters: Zero heap allocations (stack only)
    // - 17+ parameters: Single heap allocation (very rare case)
    // - No unnecessary into_vec() conversion
    let mut result: SmallVec<[FastParameter; 16]> = SmallVec::with_capacity(len);

    for param in params.iter() {
        if type_mapping::is_expandable_iterable(&param)? {
            // Calculate remaining budget and pass it to prevent unbounded generator expansion
            let remaining = (2100_usize).saturating_sub(result.len());
            expand_iterable_to_fast_params(&param, &mut result, remaining)?;
        } else {
            result.push(python_to_fast_parameter(&param)?);
        }
    }

    // Final validation: ensure we haven't exceeded the limit
    if result.len() > 2100 {
        return Err(PyValueError::new_err(format!(
            "SQL Server parameter limit exceeded: {} parameters (max: 2,100)",
            result.len()
        )));
    }

    Ok(result)
}

/// Expand a Python iterable into individual FastParameter objects with minimal allocations.
/// 
/// **IMPORTANT**: The `remaining` parameter enforces a hard limit on expansion to prevent DoS attacks
/// from generators that could otherwise yield unlimited items. This function will short-circuit
/// and return an error if the remaining budget is exhausted before the iterator is consumed.
fn expand_iterable_to_fast_params<T>(iterable: &Bound<PyAny>, result: &mut T, mut remaining: usize) -> PyResult<()>
where
    T: Extend<FastParameter>,
{
    use pyo3::types::{PyList, PyTuple};

    // Fast path for common collection types - avoid iterator overhead
    if let Ok(list) = iterable.cast::<PyList>() {
        for item in list.iter() {
            if remaining == 0 {
                return Err(PyValueError::new_err(
                    "Parameter expansion exceeded SQL Server limit of 2,100 parameters"
                ));
            }
            let param = python_to_fast_parameter(&item)?;
            result.extend(std::iter::once(param));
            remaining -= 1;
        }
        return Ok(());
    }

    if let Ok(tuple) = iterable.cast::<PyTuple>() {
        for item in tuple.iter() {
            if remaining == 0 {
                return Err(PyValueError::new_err(
                    "Parameter expansion exceeded SQL Server limit of 2,100 parameters"
                ));
            }
            let param = python_to_fast_parameter(&item)?;
            result.extend(std::iter::once(param));
            remaining -= 1;
        }
        return Ok(());
    }

    // Fallback for generic iterables (generators, custom iterators, etc.) - use PyO3's optimized iteration
    // The remaining counter prevents unbounded expansion from malicious generators
    let py = iterable.py();
    let iter = iterable.call_method0("__iter__")?;

    let mut batch: SmallVec<[FastParameter; 16]> = SmallVec::new();

    loop {
        match iter.call_method0("__next__") {
            Ok(item) => {
                if remaining == 0 {
                    return Err(PyValueError::new_err(
                        "Parameter expansion exceeded SQL Server limit of 2,100 parameters"
                    ));
                }
                batch.push(python_to_fast_parameter(&item)?);
                remaining -= 1;

                // Batch extend every 16 items to reduce extend() call overhead
                if batch.len() == 16 {
                    result.extend(batch.drain(..));
                }
            }
            Err(err) => {
                // Check if it's StopIteration (normal end of iteration)
                if err.is_instance_of::<pyo3::exceptions::PyStopIteration>(py) {
                    break;
                } else {
                    return Err(err);
                }
            }
        }
    }

    // Extend any remaining items in the batch
    if !batch.is_empty() {
        result.extend(batch);
    }

    Ok(())
}

/// Class to store a typed null value
/// 
/// This is required as some SQL Server features such as stored procedures etc. sometimes require type information for which is 
/// not possible for nulls when just using `None`. In such cases, SQL Server will complain about being unable to cast 'tinyint'
/// to the desired data type.
#[pyclass(name = "TypedNull", from_py_object)]
#[derive(Debug, Clone)]
pub enum TypedNull {
    U8,
    I16,
    I32,
    I64,
    F32,
    F64,
    Bit,
    String,
    Guid,
    Binary,
    Numeric,
    Xml,
    DateTime,
    SmallDateTime,
    Time,
    Date,
    DateTime2,
    DateTimeOffset
}

impl tiberius::ToSql for TypedNull {
    fn to_sql(&self) -> tiberius::ColumnData<'_> {
        match self {
            TypedNull::U8 => tiberius::ColumnData::U8(None),
            TypedNull::I16 => tiberius::ColumnData::I16(None),
            TypedNull::I32 => tiberius::ColumnData::I32(None),
            TypedNull::I64 => tiberius::ColumnData::I64(None),
            TypedNull::F32 => tiberius::ColumnData::F32(None),
            TypedNull::F64 => tiberius::ColumnData::F64(None),
            TypedNull::Bit => tiberius::ColumnData::Bit(None),
            TypedNull::String => tiberius::ColumnData::String(None),
            TypedNull::Guid => tiberius::ColumnData::Guid(None),
            TypedNull::Binary => tiberius::ColumnData::Binary(None),
            TypedNull::Numeric => tiberius::ColumnData::Numeric(None),
            TypedNull::Xml => tiberius::ColumnData::Xml(None),
            TypedNull::DateTime => tiberius::ColumnData::DateTime(None),
            TypedNull::SmallDateTime => tiberius::ColumnData::SmallDateTime(None),
            TypedNull::Time => tiberius::ColumnData::Time(None),
            TypedNull::Date => tiberius::ColumnData::Date(None),
            TypedNull::DateTime2 => tiberius::ColumnData::DateTime2(None),
            TypedNull::DateTimeOffset => tiberius::ColumnData::DateTimeOffset(None),
        }
    }
}

#[pymethods]
impl TypedNull {
    #[classattr]
    const TINYINT: TypedNull = TypedNull::U8;
    #[classattr]
    const SMALLINT: TypedNull = TypedNull::I16;
    #[classattr]
    const INT: TypedNull = TypedNull::I32;
    #[classattr]
    const BIGINT: TypedNull = TypedNull::I64;
    #[classattr]
    const FLOAT32: TypedNull = TypedNull::F32;
    #[classattr]
    const FLOAT64: TypedNull = TypedNull::F64;
    #[classattr]
    const BIT: TypedNull = TypedNull::Bit;
    #[classattr]
    const STRING: TypedNull = TypedNull::String;
    #[classattr]
    const GUID: TypedNull = TypedNull::Guid;
    #[classattr]
    const BINARY: TypedNull = TypedNull::Binary;
    #[classattr]
    const NUMERIC: TypedNull = TypedNull::Numeric;
    #[classattr]
    const XML: TypedNull = TypedNull::Xml;
    #[classattr]
    const DATETIME: TypedNull = TypedNull::DateTime;
    #[classattr]
    const SMALLDATETIME: TypedNull = TypedNull::SmallDateTime;
    #[classattr]
    const TIME: TypedNull = TypedNull::Time;
    #[classattr]
    const DATE: TypedNull = TypedNull::Date;
    #[classattr]
    const DATETIME2: TypedNull = TypedNull::DateTime2;
    #[classattr]
    const DATETIMEOFFSET: TypedNull = TypedNull::DateTimeOffset;

    pub fn __str__(&self) -> String {
        match self {
            TypedNull::U8 => "TINYINT".into(),
            TypedNull::I16 => "SMALLINT".into(),
            TypedNull::I32 => "INT".into(),
            TypedNull::I64 => "BIGINT".into(),
            TypedNull::F32 => "FLOAT32".into(),
            TypedNull::F64 => "FLOAT64".into(),
            TypedNull::Bit => "BIT".into(),
            TypedNull::String => "STRING".into(),
            TypedNull::Guid => "GUID".into(),
            TypedNull::Binary => "BINARY".into(),
            TypedNull::Numeric => "NUMERIC".into(),
            TypedNull::Xml => "XML".into(),
            TypedNull::DateTime => "DATETIME".into(),
            TypedNull::SmallDateTime => "SMALLDATETIME".into(),
            TypedNull::Time => "TIME".into(),
            TypedNull::Date => "DATE".into(),
            TypedNull::DateTime2 => "DATETIME2".into(),
            TypedNull::DateTimeOffset => "DATETIMEOFFSET".into(),
        }
    }

    pub fn __repr__(&self) -> String {
        format!("TypedNull.{}", self.__str__())
    }
}