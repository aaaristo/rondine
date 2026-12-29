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
    total(sum)
}
fn total(s: [f32; LANES]) -> f32 {
    ((s[0] + s[4]) + (s[2] + s[6])) + ((s[1] + s[5]) + (s[3] + s[7]))
}

pub fn sum(a: &[f32]) -> f32 {
    lanes(a.len(), |i| a[i])
}

#[cfg(not(target_arch = "wasm32"))]
pub fn dot(a: &[f32], b: &[f32]) -> f32 {
    let n = a.len().min(b.len());
    let (a, b) = (&a[..n], &b[..n]);
    lanes(n, |i| a[i] * b[i])
}
/// Adds `b` times `by` to `a`.
#[cfg(not(target_arch = "wasm32"))]
pub fn add_scaled(a: &mut [f32], b: &[f32], by: f32) {
    a.iter_mut().zip(b).for_each(|(a, b)| *a += b * by);
}

/// Adds in the same order as `lanes`.
#[cfg(target_arch = "wasm32")]
#[target_feature(enable = "simd128")]
pub fn dot(a: &[f32], b: &[f32]) -> f32 {
    use core::arch::wasm32::*;
    let n = a.len().min(b.len());
    let ((a, a_rest), (b, b_rest)) = (a[..n].as_chunks::<LANES>(), b[..n].as_chunks::<LANES>());
    let mut low = f32x4_splat(0.0);
    let mut high = f32x4_splat(0.0);
    for (a, b) in a.iter().zip(b) {
        // SAFETY: both are 32 bytes long, and loading needs no alignment
        unsafe {
            low = f32x4_add(low, f32x4_mul(v128_load(a.as_ptr().cast()), v128_load(b.as_ptr().cast())));
            high = f32x4_add(high, f32x4_mul(v128_load(a[4..].as_ptr().cast()), v128_load(b[4..].as_ptr().cast())));
        }
    }
    let mut sum = [0.0f32; LANES];
    // SAFETY: as above
    unsafe {
        v128_store(sum[..4].as_mut_ptr().cast(), low);
        v128_store(sum[4..].as_mut_ptr().cast(), high);
    }
    for ((s, a), b) in sum.iter_mut().zip(a_rest).zip(b_rest) {
        *s += a * b;
    }
    total(sum)
}
/// Adds `b` times `by` to `a`.
#[cfg(target_arch = "wasm32")]
#[target_feature(enable = "simd128")]
pub fn add_scaled(a: &mut [f32], b: &[f32], by: f32) {
    use core::arch::wasm32::*;
    let ((a, a_rest), (b, b_rest)) = (a.as_chunks_mut::<4>(), b.as_chunks::<4>());
    let many = f32x4_splat(by);
    for (a, b) in a.iter_mut().zip(b) {
        // SAFETY: both are 16 bytes long, and loading needs no alignment
        unsafe {
            let sum = f32x4_add(v128_load(a.as_ptr().cast()), f32x4_mul(v128_load(b.as_ptr().cast()), many));
            v128_store(a.as_mut_ptr().cast(), sum);
        }
    }
    a_rest.iter_mut().zip(b_rest).for_each(|(a, b)| *a += b * by);
}

/// `a` are values of a byte, `b` are signed bytes. Exact: 16384 products of at most 127 * 127 fit easily.
///
/// Most of the time is spent here and in `dot`, `add_scaled` and `gelu_all`, so they don't rely on what the
/// compiler finds out: Workers are built for size, which makes it miss these.
#[cfg(target_arch = "wasm32")]
#[target_feature(enable = "simd128")]
pub fn dot_bytes(a: &[i16], b: &[u8]) -> i32 {
    use core::arch::wasm32::*;
    let ((a, a_rest), (b, b_rest)) = (a.as_chunks::<16>(), b.as_chunks::<16>());
    let mut sum = i32x4_splat(0);
    for (a, b) in a.iter().zip(b) {
        // SAFETY: 32 and 16 bytes long, and loading needs no alignment
        let (low, high, b) = unsafe { (v128_load(a.as_ptr().cast()), v128_load(a[8..].as_ptr().cast()), v128_load(b.as_ptr().cast())) };
        sum = i32x4_add(sum, i32x4_dot_i16x8(low, i16x8_extend_low_i8x16(b)));
        sum = i32x4_add(sum, i32x4_dot_i16x8(high, i16x8_extend_high_i8x16(b)));
    }
    let sum = i32x4_add(sum, i32x4_shuffle::<2, 3, 0, 1>(sum, sum));
    let sum = i32x4_extract_lane::<0>(sum) + i32x4_extract_lane::<1>(sum);
    sum + a_rest.iter().zip(b_rest).map(|(a, b)| i32::from(*a) * i32::from(*b as i8)).sum::<i32>()
}

#[cfg(not(target_arch = "wasm32"))]
pub fn dot_bytes(a: &[i16], b: &[u8]) -> i32 {
    a.iter().zip(b).map(|(a, b)| i32::from(*a) * i32::from(*b as i8)).sum()
}

/// ln 2 in two parts, the first with few digits, so that nothing is lost.
const LN2_HIGH: f32 = 0.693_359_4;
const LN2_LOW: f32 = -2.121_944_4e-4;
const EXP: [f32; 7] = [1.0 / 720.0, 1.0 / 120.0, 1.0 / 24.0, 1.0 / 6.0, 0.5, 1.0, 1.0];
const ERF_T: f32 = 0.327_591_1;
const ERF: [f32; 5] = [1.061_405_4, -1.453_152_1, 1.421_413_8, -0.284_496_72, 0.254_829_6];

pub fn exp(x: f32) -> f32 {
    let x = x.clamp(-87.0, 88.0);
    let n = (x * std::f32::consts::LOG2_E).round_ties_even();
    let r = x - n * LN2_HIGH - n * LN2_LOW;
    let p = EXP[1..].iter().fold(EXP[0], |p, c| c + r * p);
    p * f32::from_bits(((n as i32 + 127) as u32) << 23)
}

/// `x` times the share of the normal distribution below `x` (Abramowitz and Stegun 7.1.26).
pub fn gelu(x: f32) -> f32 {
    let z = x.abs() * std::f32::consts::FRAC_1_SQRT_2;
    let t = 1.0 / (1.0 + ERF_T * z);
    let p = t * ERF[1..].iter().fold(ERF[0], |p, c| c + t * p);
    let upper = 0.5 * p * exp(-z * z);
    x * if x >= 0.0 { 1.0 - upper } else { upper }
}

#[cfg(not(target_arch = "wasm32"))]
pub fn gelu_all(x: &mut [f32]) {
    x.iter_mut().for_each(|v| *v = gelu(*v));
}

/// The same operations as `exp`, in the same order.
#[cfg(target_arch = "wasm32")]
#[target_feature(enable = "simd128")]
fn exp4(x: core::arch::wasm32::v128) -> core::arch::wasm32::v128 {
    use core::arch::wasm32::*;
    let s = |v: f32| f32x4_splat(v);
    let x = f32x4_min(f32x4_max(x, s(-87.0)), s(88.0));
    let n = f32x4_nearest(f32x4_mul(x, s(std::f32::consts::LOG2_E)));
    let r = f32x4_sub(f32x4_sub(x, f32x4_mul(n, s(LN2_HIGH))), f32x4_mul(n, s(LN2_LOW)));
    let mut p = s(EXP[0]);
    for c in &EXP[1..] {
        p = f32x4_add(s(*c), f32x4_mul(r, p));
    }
    f32x4_mul(p, i32x4_shl(i32x4_add(i32x4_trunc_sat_f32x4(n), i32x4_splat(127)), 23))
}

/// The same operations as `gelu`, in the same order.
#[cfg(target_arch = "wasm32")]
#[target_feature(enable = "simd128")]
pub fn gelu_all(x: &mut [f32]) {
    use core::arch::wasm32::*;
    let s = |v: f32| f32x4_splat(v);
    let (four, rest) = x.as_chunks_mut::<4>();
    for v in four {
        // SAFETY: 16 bytes long, and loading needs no alignment
        let x = unsafe { v128_load(v.as_ptr().cast()) };
        let z = f32x4_mul(f32x4_abs(x), s(std::f32::consts::FRAC_1_SQRT_2));
        let t = f32x4_div(s(1.0), f32x4_add(s(1.0), f32x4_mul(s(ERF_T), z)));
        let mut p = s(ERF[0]);
        for c in &ERF[1..] {
            p = f32x4_add(s(*c), f32x4_mul(t, p));
        }
        let upper = f32x4_mul(f32x4_mul(s(0.5), f32x4_mul(t, p)), exp4(f32x4_mul(f32x4_neg(z), z)));
        let share = v128_bitselect(f32x4_sub(s(1.0), upper), upper, f32x4_ge(x, s(0.0)));
        // SAFETY: as above
        unsafe { v128_store(v.as_mut_ptr().cast(), f32x4_mul(x, share)) };
    }
    rest.iter_mut().for_each(|v| *v = gelu(*v));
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
        assert_eq!(dot_bytes(&[3; 21], &[0xfe; 21]), -126);
        assert_eq!(dot_bytes(&[127; 1536], &[0x81; 1536]), -127 * 127 * 1536);
    }
}
