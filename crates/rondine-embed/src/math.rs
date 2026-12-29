//! Functions that give the same bits everywhere. The standard library's `exp` depends on the platform.

const LANES: usize = 8;

/// Adds in eight lanes: a fixed order the compiler can still do in parallel.
fn lanes(n: usize, f: impl Fn(usize) -> f32) -> f32 {
    let mut sum = [0.0f32; LANES];
    let whole = n / LANES * LANES;
    let mut i = 0;
    while i < whole {
        for (l, s) in sum.iter_mut().enumerate() {
            *s += f(i + l);
        }
        i += LANES;
    }
    for (l, s) in sum.iter_mut().enumerate().take(n - whole) {
        *s += f(whole + l);
    }
    ((sum[0] + sum[4]) + (sum[2] + sum[6])) + ((sum[1] + sum[5]) + (sum[3] + sum[7]))
}

pub fn sum(a: &[f32]) -> f32 {
    lanes(a.len(), |i| a[i])
}
pub fn dot(a: &[f32], b: &[f32]) -> f32 {
    let n = a.len().min(b.len());
    let (a, b) = (&a[..n], &b[..n]);
    lanes(n, |i| a[i] * b[i])
}
/// `b` are signed bytes. Exact: 16384 products of at most 127 * 127 fit easily.
pub fn dot_bytes(a: &[i8], b: &[u8]) -> i32 {
    a.iter().zip(b).map(|(a, b)| i32::from(i16::from(*a) * i16::from(*b as i8))).sum()
}

pub fn exp(x: f32) -> f32 {
    let x = x.clamp(-87.0, 88.0);
    let n = (x * std::f32::consts::LOG2_E).round_ties_even();
    // ln 2 in two parts, the first with few digits, so that nothing is lost
    let r = x - n * 0.693_359_4 - n * -2.121_944_4e-4;
    let p = 1.0 + r * (1.0 + r * (0.5 + r * (1.0 / 6.0 + r * (1.0 / 24.0 + r * (1.0 / 120.0 + r * (1.0 / 720.0))))));
    p * f32::from_bits(((n as i32 + 127) as u32) << 23)
}

/// `x` times the share of the normal distribution below `x` (Abramowitz and Stegun 7.1.26).
pub fn gelu(x: f32) -> f32 {
    let z = x.abs() * std::f32::consts::FRAC_1_SQRT_2;
    let t = 1.0 / (1.0 + 0.327_591_1 * z);
    let p = t * (0.254_829_6 + t * (-0.284_496_72 + t * (1.421_413_8 + t * (-1.453_152_1 + t * 1.061_405_4))));
    let upper = 0.5 * p * exp(-z * z);
    if x >= 0.0 { x * (1.0 - upper) } else { x * upper }
}

pub fn softmax(x: &mut [f32]) {
    let max = x.iter().copied().fold(f32::MIN, f32::max);
    x.iter_mut().for_each(|v| *v = exp(*v - max));
    let total = sum(x);
    x.iter_mut().for_each(|v| *v /= total);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn close_to_the_real_functions() {
        for i in -8000..=8000 {
            let x = i as f32 / 100.0;
            let want = (x as f64).exp();
            assert!((exp(x) as f64 / want - 1.0).abs() < 1e-6, "exp {x}");
        }
        for (x, want) in [(0.0, 0.0), (1.0, 0.841_344_7), (-1.0, -0.158_655_3), (3.0, 2.995_950_2), (-3.0, -0.004_049_7)] {
            assert!((gelu(x) - want).abs() < 1e-6, "gelu {x}: {}", gelu(x));
        }
        let mut s = [1.0, 2.0, 3.0];
        softmax(&mut s);
        assert!((s[2] - 0.665_240_9).abs() < 1e-6 && (sum(&s) - 1.0).abs() < 1e-6);
        assert_eq!(dot_bytes(&[127; 1536], &[0x81; 1536]), -127 * 127 * 1536);
    }
}
