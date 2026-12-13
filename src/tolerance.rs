//! Optional absolute and relative error bounds for scalar floating-point columns.

use serde::{Deserialize, Serialize};
use std::{fmt, io};

/// A finite, nonnegative error budget. The default requires exact results.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "Bounds")]
pub struct FloatTolerance {
    absolute: f64,
    relative: f64,
}

// Constructors and deserialization reject NaN, so equality is reflexive.
impl Eq for FloatTolerance {}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Bounds {
    absolute: f64,
    relative: f64,
}

impl TryFrom<Bounds> for FloatTolerance {
    type Error = io::Error;

    fn try_from(value: Bounds) -> io::Result<Self> {
        Self::new(value.absolute, value.relative)
    }
}

impl FloatTolerance {
    /// Accept a finite FLOAT or DOUBLE when the absolute difference is at most
    /// `absolute + relative * abs(spark)`. Both bounds must be finite and nonnegative.
    pub fn new(absolute: f64, relative: f64) -> io::Result<Self> {
        if [absolute, relative]
            .iter()
            .any(|x| !x.is_finite() || *x < 0.0)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "float tolerances must be finite and nonnegative",
            ));
        }
        // Treat -0 as 0 in both reports and baseline fingerprints.
        Ok(Self {
            absolute: absolute.abs(),
            relative: relative.abs(),
        })
    }

    pub fn absolute(self) -> f64 {
        self.absolute
    }
    pub fn relative(self) -> f64 {
        self.relative
    }

    pub fn is_exact(&self) -> bool {
        *self == Self::default()
    }

    fn close(self, expected: f64, actual: f64) -> bool {
        if !expected.is_finite() || !actual.is_finite() {
            return false;
        }
        let delta = (actual - expected).abs();
        let limit = self.absolute + self.relative * expected.abs();
        // Near zero, the product can round up to an entire subnormal step.
        if limit.is_subnormal() && expected != 0.0 {
            return delta <= self.absolute
                || (delta - self.absolute) / expected.abs() <= self.relative;
        }
        if delta.is_finite() || limit.is_finite() {
            return delta <= limit;
        }
        // Both overflowed. Scale before subtracting opposite signs.
        let scale = actual.abs().max(expected.abs());
        (actual / scale - expected / scale).abs()
            <= self.absolute / scale + self.relative * (expected.abs() / scale)
    }

    pub(crate) fn text(self, ty: &str, expected: &str, actual: &str) -> bool {
        let parse = |s: &str| match ty {
            "double" => s.parse::<f64>().ok(),
            "float" => s.parse::<f32>().ok().map(f64::from),
            _ => None,
        };
        parse(expected)
            .zip(parse(actual))
            .is_some_and(|(a, b)| self.close(a, b))
    }

    pub(crate) fn typed(self, ty: &str, expected: &str, actual: &str) -> bool {
        if !matches!(ty, "float" | "double") {
            return false;
        }
        let parse = |s| {
            let n = from_hex(s)?;
            (ty == "double" || f64::from(n as f32) == n).then_some(n)
        };
        parse(expected)
            .zip(parse(actual))
            .is_some_and(|(a, b)| self.close(a, b))
    }
}

impl fmt::Display for FloatTolerance {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.is_exact() {
            f.write_str("exact")
        } else {
            write!(f, "atol={:e}, rtol={:e}", self.absolute, self.relative)
        }
    }
}

// Decode the documented suite's Python float.hex() values without rounding
// subnormals or accepting malformed legacy strings as a number.
fn from_hex(text: &str) -> Option<f64> {
    let unsigned = text.strip_prefix('-').unwrap_or(text);
    let (mantissa, exp) = unsigned.strip_prefix("0x")?.split_once('p')?;
    let (digit, fraction) = mantissa.split_once('.')?;
    let exponent = match digit {
        "0" => 0,
        "1" => u64::try_from(exp.parse::<i32>().ok()?.checked_add(1023)?).ok()?,
        _ => return None,
    };
    if exponent >= 2047 || fraction.len() > 13 {
        return None;
    }
    let sign = u64::from(text.starts_with('-')) << 63;
    let bits = sign | (exponent << 52) | u64::from_str_radix(fraction, 16).ok()?;
    let value = f64::from_bits(bits);
    (crate::sql_result::float_hex(value) == text).then_some(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extreme_magnitudes_do_not_turn_rounding_into_a_pass() -> io::Result<()> {
        let tiny = f64::from_bits(1);
        assert!(!FloatTolerance::new(0.0, 0.75)?.close(tiny, 0.0));
        assert!(FloatTolerance::new(0.0, 1.0)?.close(tiny, 0.0));
        assert!(!FloatTolerance::new(0.0, 1.5)?.close(f64::MAX, -f64::MAX));
        assert!(FloatTolerance::new(0.0, 2.0)?.close(f64::MAX, -f64::MAX));
        Ok(())
    }
}
