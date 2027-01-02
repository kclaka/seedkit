//! Storage-type fallback for columns without a semantic classification.

use rand::Rng;

use crate::generate::value::Value;
use crate::schema::types::{Column, DataType, ParsedCheck};

#[derive(Debug, Clone)]
pub enum NumericFallback {
    Integer { min: i64, max: i64 },
    Decimal { max_units: i64, scale: i32 },
    Real { single_precision: bool },
}

impl NumericFallback {
    pub fn for_column(col: &Column) -> Option<Self> {
        use DataType::*;
        let (min, max) = match col.data_type {
            SmallInt if col.raw_type.eq_ignore_ascii_case("tinyint") => {
                (i8::MIN.into(), i8::MAX.into())
            }
            SmallInt => (i16::MIN.into(), i16::MAX.into()),
            Integer | Serial => (i32::MIN.into(), i32::MAX.into()),
            BigInt | BigSerial => (i64::MIN, i64::MAX),
            Float | Double => {
                return Some(Self::Real {
                    single_precision: col.data_type == Float,
                })
            }
            Numeric | Money => {
                // Four fractional digits normally suffice. For e.g. NUMERIC(2,6)
                // retain the leading fractional zeroes and both significant digits.
                let precision = col.numeric_precision.unwrap_or(15) as i32;
                let declared_scale = col.numeric_scale.unwrap_or(2) as i32;
                let whole_digits = precision - declared_scale;
                let scale = declared_scale.min(4 + (-whole_digits).max(0));
                let digits = (whole_digits + scale).clamp(0, 15) as u32;
                return Some(Self::Decimal {
                    max_units: 10_i64.pow(digits) - 1,
                    scale,
                });
            }
            _ => return None,
        };
        Some(Self::Integer { min, max })
    }

    /// The smallest and largest value the column's type holds, where it has
    /// a limit: an integer's width, or a decimal's precision and scale.
    pub fn type_bounds(&self) -> Option<(f64, f64)> {
        match *self {
            Self::Integer { min, max } => Some((min as f64, max as f64)),
            Self::Decimal { max_units, scale } => {
                let largest = max_units as f64 / 10_f64.powi(scale);
                Some((-largest, largest))
            }
            Self::Real { .. } => None,
        }
    }

    pub fn sample(&self, rng: &mut impl Rng, checks: &[ParsedCheck]) -> Option<Value> {
        self.sample_bounds(
            rng,
            check_bounds(checks).unwrap_or((f64::NEG_INFINITY, f64::INFINITY)),
        )
    }

    pub(super) fn sample_bounds(
        &self,
        rng: &mut impl Rng,
        (low, high): (f64, f64),
    ) -> Option<Value> {
        match *self {
            Self::Integer { min, max } => {
                let (a, b) = window(low.ceil().max(min as f64), high.floor().min(max as f64))?;
                Some(Value::Int(rng.random_range((a as i64)..=(b as i64))))
            }
            Self::Decimal { max_units, scale } => {
                let factor = 10_f64.powi(scale);
                if !factor.is_finite() || factor == 0.0 {
                    return (low <= 0.0 && high >= 0.0).then_some(Value::Float(0.0));
                }
                let mut a = ((low * factor).ceil() as i64).max(-max_units);
                let mut b = ((high * factor).floor() as i64).min(max_units);
                // Multiplication can round a strict endpoint onto an integer tick.
                if (a as f64) / factor < low {
                    a = a.saturating_add(1);
                }
                if (b as f64) / factor > high {
                    b = b.saturating_sub(1);
                }
                let (a, b) = window(a as f64, b as f64)?;
                Some(Value::Float(
                    rng.random_range((a as i64)..=(b as i64)) as f64 / factor,
                ))
            }
            Self::Real { single_precision } => {
                let (a, b) = window(low, high)?;
                if single_precision {
                    let mut start = a as f32;
                    let mut end = b as f32;
                    if f64::from(start) < a {
                        start = start.next_up();
                    }
                    if f64::from(end) > b {
                        end = end.next_down();
                    }
                    if !start.is_finite() || !end.is_finite() || start > end {
                        return None;
                    }
                    Some(Value::Float(f64::from(rng.random_range(start..=end))))
                } else {
                    Some(Value::Float(rng.random_range(a..=b)))
                }
            }
        }
    }
}

/// The inclusive numeric range a column's CHECK constraints allow, or `None`
/// when they don't bound it numerically.
pub fn check_bounds(checks: &[ParsedCheck]) -> Option<(f64, f64)> {
    let (mut low, mut high) = (f64::NEG_INFINITY, f64::INFINITY);
    let mut bounded = false;
    for check in checks {
        match check {
            ParsedCheck::GreaterThanOrEqual { value, .. } => low = low.max(*value),
            ParsedCheck::GreaterThan { value, .. } => low = low.max(value.next_up()),
            ParsedCheck::LessThanOrEqual { value, .. } => high = high.min(*value),
            ParsedCheck::LessThan { value, .. } => high = high.min(value.next_down()),
            ParsedCheck::Between {
                low: a, high: b, ..
            } => {
                low = low.max(*a);
                high = high.min(*b);
            }
            _ => continue,
        }
        bounded = true;
    }
    bounded.then_some((low, high))
}

fn window(low: f64, high: f64) -> Option<(f64, f64)> {
    if low > high {
        return None;
    }
    let start = 0.0_f64.clamp(low, high);
    if high < 0.0 {
        Some(((high - 10_000.0).max(low), high))
    } else {
        Some((start, (start + 10_000.0).min(high)))
    }
}

/// A finite lattice of representable values. BIGINT needs 65 bits for its cardinality.
#[derive(Clone, Copy, Debug)]
pub struct Ticks {
    pub low: i64,
    pub high: i64,
    pub scale: Option<u32>,
}

impl Ticks {
    pub fn for_range(
        col: &Column,
        checks: &[ParsedCheck],
        range: Option<(f64, f64)>,
        scale: Option<u32>,
    ) -> Option<Self> {
        let (mut lo, mut hi) = match NumericFallback::for_column(col)? {
            NumericFallback::Integer { min, max } => {
                let (min, max) = if col.raw_type.eq_ignore_ascii_case("mediumint") {
                    (-8_388_608, 8_388_607)
                } else {
                    (min, max)
                };
                if col.mysql_unsigned == Some(true) {
                    // Generated integers and foreign keys are represented by i64.
                    (0, (i128::from(max) * 2 + 1).min(i128::from(i64::MAX)))
                } else {
                    (i128::from(min), i128::from(max))
                }
            }
            _ => {
                let digits = col
                    .numeric_precision
                    .map(|p| {
                        p.saturating_sub(col.numeric_scale.unwrap_or(0))
                            .saturating_add(scale.unwrap_or(0))
                    })
                    .unwrap_or(15)
                    .min(15);
                let limit = 10_i128.pow(digits) - 1;
                (-limit, limit)
            }
        };
        let (mut a, mut b) = check_bounds(checks).unwrap_or((f64::NEG_INFINITY, f64::INFINITY));
        if let Some((min, max)) = range {
            a = a.max(min);
            b = b.min(max);
        }
        let factor = 10_f64.powi(scale.unwrap_or(0) as i32);
        // Compare the rescaled endpoint too. For example 0.29*100 can round down.
        if a.is_finite() {
            let n = (a * factor).floor() as i128;
            lo = lo.max(n.saturating_add(i128::from((n as f64) / factor < a)));
        }
        if b.is_finite() {
            let n = (b * factor).ceil() as i128;
            hi = hi.min(n.saturating_sub(i128::from((n as f64) / factor > b)));
        }
        (lo <= hi).then_some(Self {
            low: lo as i64,
            high: hi as i64,
            scale,
        })
    }

    pub fn count(self) -> u128 {
        (i128::from(self.high) - i128::from(self.low) + 1) as u128
    }

    pub fn value(self, n: i64) -> Value {
        match self.scale {
            Some(places) => Value::Float(n as f64 / 10_f64.powi(places as i32)),
            None => Value::Int(n),
        }
    }
    pub fn sample(self, rng: &mut impl Rng) -> Value {
        self.value(rng.random_range(self.low..=self.high))
    }
}
