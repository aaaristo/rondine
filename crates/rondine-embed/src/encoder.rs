//! The transformer (BERT, normalized after each part).

use crate::file::{File, Layer, Linear, Norm};
use crate::math::{dot, dot_bytes, gelu, softmax, sum};
use crate::{Error, Rows};

const EPS: f32 = 1e-12;

/// Applies the matrix to every row of `x`. Each row is rounded to bytes with a scale of its own.
fn linear(file: &File, l: &Linear, x: &[f32]) -> Vec<f32> {
    let outputs = l.scales.len();
    let weights = &file.data[l.weights.clone()];
    let mut out = Vec::with_capacity(x.len() / l.inputs * outputs);
    let mut bytes = vec![0i8; l.inputs];
    for row in x.chunks_exact(l.inputs) {
        let max = row.iter().fold(0.0f32, |m, v| m.max(v.abs())).max(f32::MIN_POSITIVE);
        let (to, from) = (127.0 / max, max / 127.0);
        bytes.iter_mut().zip(row).for_each(|(b, v)| *b = (v * to).round_ties_even() as i8);
        for (o, w) in weights.chunks_exact(l.inputs).enumerate() {
            out.push(dot_bytes(&bytes, w) as f32 * (from * l.scales[o]) + l.bias[o]);
        }
    }
    out
}

fn norm(n: &Norm, x: &mut [f32]) {
    let size = n.weight.len();
    for row in x.chunks_exact_mut(size) {
        let mean = sum(row) / size as f32;
        row.iter_mut().for_each(|v| *v -= mean);
        let by = 1.0 / (dot(row, row) / size as f32 + EPS).sqrt();
        for ((v, w), b) in row.iter_mut().zip(&n.weight).zip(&n.bias) {
            *v = *v * by * w + b;
        }
    }
}

fn add(x: &mut [f32], y: &[f32]) {
    x.iter_mut().zip(y).for_each(|(x, y)| *x += y);
}

fn attention(file: &File, l: &Layer, x: &[f32]) -> Vec<f32> {
    let (hidden, heads) = (file.header.hidden, file.header.heads);
    let (tokens, size) = (x.len() / hidden, hidden / heads);
    let (q, k, v) = (linear(file, &l.query, x), linear(file, &l.key, x), linear(file, &l.value, x));
    let by = 1.0 / (size as f32).sqrt();
    let mut out = vec![0.0; x.len()];
    let mut weights = vec![0.0; tokens];
    for h in 0..heads {
        let part = |m: usize| m * hidden + h * size..m * hidden + (h + 1) * size;
        for t in 0..tokens {
            let q = &q[part(t)];
            weights.iter_mut().enumerate().for_each(|(o, w)| *w = dot(q, &k[part(o)]) * by);
            softmax(&mut weights);
            let out = &mut out[part(t)];
            for (o, w) in weights.iter().enumerate() {
                out.iter_mut().zip(&v[part(o)]).for_each(|(out, v)| *out += w * v);
            }
        }
    }
    linear(file, &l.out, &out)
}

pub fn encode(file: &File, ids: &[u32], rows: &Rows) -> Result<Vec<f32>, Error> {
    let hidden = file.header.hidden;
    let mut x = Vec::with_capacity(ids.len() * hidden);
    for (id, position) in ids.iter().zip(file.positions.chunks_exact(hidden)) {
        let row = file.word(*id).or_else(|| rows.get(id).map(Vec::as_slice)).filter(|r| r.len() == hidden + 4).ok_or(Error::MissingWord(*id))?;
        let scale = f32::from_le_bytes(row[..4].try_into().expect("4 bytes"));
        x.extend(row[4..].iter().zip(position).map(|(b, p)| f32::from(*b as i8) * scale + p));
    }
    norm(&file.input_norm, &mut x);
    for l in &file.layers {
        let mut y = attention(file, l, &x);
        add(&mut y, &x);
        norm(&l.out_norm, &mut y);
        let mut up = linear(file, &l.up, &y);
        up.iter_mut().for_each(|v| *v = gelu(*v));
        x = linear(file, &l.down, &up);
        add(&mut x, &y);
        norm(&l.down_norm, &mut x);
    }
    let mut out = vec![0.0; hidden];
    x.chunks_exact(hidden).for_each(|row| add(&mut out, row));
    let by = 1.0 / dot(&out, &out).sqrt().max(f32::MIN_POSITIVE);
    out.iter_mut().for_each(|v| *v *= by);
    Ok(out)
}
