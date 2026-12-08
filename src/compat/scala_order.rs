//! Spark serializes Scala `Map`s and `Set`s, so the order of keys in its JSON
//! output is the iteration order of Scala 2.13 collections. This module
//! reproduces those orders so responses are byte-identical.

use super::javafmt::java_string_hash;

/// Scala's `##` for the key types Spark uses as map keys.
pub trait ScalaHash {
    fn scala_hash(&self) -> i32;
}

impl ScalaHash for i32 {
    fn scala_hash(&self) -> i32 {
        *self
    }
}

impl ScalaHash for i64 {
    fn scala_hash(&self) -> i32 {
        let iv = *self as i32;
        if iv as i64 == *self {
            iv
        } else {
            (*self ^ ((*self as u64) >> 32) as i64) as i32
        }
    }
}

impl ScalaHash for String {
    fn scala_hash(&self) -> i32 {
        java_string_hash(self)
    }
}

impl ScalaHash for &str {
    fn scala_hash(&self) -> i32 {
        java_string_hash(self)
    }
}

/// `scala.collection.Hashing.improve`, used by immutable HashMap/HashSet.
fn improve(hcode: i32) -> u32 {
    let mut h: i32 = hcode.wrapping_add(!(hcode.wrapping_shl(9)));
    h ^= ((h as u32) >> 14) as i32;
    h = h.wrapping_add(h.wrapping_shl(4));
    h ^= ((h as u32) >> 10) as i32;
    h as u32
}

/// Iteration order of an immutable Scala `Map`/`Set` built by inserting `keys`
/// in the given order (Map1..Map4 keep insertion order; larger maps are CHAMP
/// tries whose order depends only on hashes).
pub fn immutable_order<K: ScalaHash>(keys: &[K]) -> Vec<usize> {
    if keys.len() <= 4 {
        return (0..keys.len()).collect();
    }
    let hashed: Vec<(u32, usize)> = keys.iter().enumerate().map(|(i, k)| (improve(k.scala_hash()), i)).collect();
    let mut out = Vec::with_capacity(keys.len());
    champ_order(&hashed, 0, &mut out);
    out
}

fn champ_order(entries: &[(u32, usize)], shift: u32, out: &mut Vec<usize>) {
    if shift >= 32 {
        // hash collision node: insertion order
        let mut e = entries.to_vec();
        e.sort_by_key(|x| x.1);
        out.extend(e.into_iter().map(|x| x.1));
        return;
    }
    let mut groups: std::collections::BTreeMap<u32, Vec<(u32, usize)>> = Default::default();
    for &(h, i) in entries {
        groups.entry((h >> shift) & 0x1f).or_default().push((h, i));
    }
    // payload (single entries) first, in bit order; then sub-nodes in bit order
    for g in groups.values() {
        if g.len() == 1 {
            out.push(g[0].1);
        }
    }
    for g in groups.values() {
        if g.len() > 1 {
            if g.iter().all(|x| x.0 == g[0].0) {
                champ_order(g, 32, out);
            } else {
                champ_order(g, shift + 5, out);
            }
        }
    }
}

/// Iteration order of a `scala.collection.mutable.HashMap` after inserting
/// `keys` (distinct) in order with the default initial capacity.
pub fn mutable_order<K: ScalaHash>(keys: &[K]) -> Vec<usize> {
    let mut len: usize = 16;
    for size in 0..keys.len() {
        if (size + 1) as f64 >= len as f64 * 0.75 {
            len *= 2;
        }
    }
    let mut v: Vec<(usize, u32, usize)> = keys
        .iter()
        .enumerate()
        .map(|(i, k)| {
            let h = k.scala_hash();
            let improved = (h ^ ((h as u32) >> 16) as i32) as u32;
            ((improved as usize) & (len - 1), improved, i)
        })
        .collect();
    // within a bucket nodes are kept sorted by (signed) hash
    v.sort_by(|a, b| a.0.cmp(&b.0).then((a.1 as i32).cmp(&(b.1 as i32))).then(a.2.cmp(&b.2)));
    v.into_iter().map(|x| x.2).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn apply<K: Clone + ScalaHash>(keys: &[K]) -> Vec<K> {
        immutable_order(keys).into_iter().map(|i| keys[i].clone()).collect()
    }

    // Reference orders produced by scala-library 2.13.16 (see tools/ScalaOrder.java).
    #[test]
    fn longs_match_scala() {
        let keys: Vec<i64> = vec![15, 14, 13, 12, 11, 10, 9, 8];
        assert_eq!(apply(&keys), vec![10, 14, 9, 13, 12, 11, 8, 15]);
    }

    #[test]
    fn strings_match_scala() {
        let keys: Vec<String> = ["alpha", "beta", "gamma", "delta", "epsilon", "zeta", "eta", "theta", "stdout", "stderr"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let got = apply(&keys);
        let want: Vec<&str> = vec!["alpha", "stdout", "zeta", "epsilon", "theta", "stderr", "gamma", "eta", "delta", "beta"];
        assert_eq!(got, want.iter().map(|s| s.to_string()).collect::<Vec<_>>());
    }

    #[test]
    fn ints_match_scala() {
        let keys: Vec<i32> = (0..40).map(|k| k * 7).collect();
        let want = vec![
            0, 217, 56, 42, 189, 77, 161, 259, 49, 35, 112, 63, 182, 119, 14, 196, 238, 84, 147, 133, 28, 70, 21, 252, 224,
            105, 266, 7, 245, 98, 140, 91, 154, 175, 231, 203, 168, 273, 210, 126,
        ];
        assert_eq!(apply(&keys), want);
    }

    #[test]
    fn big_longs_match_scala() {
        let keys: Vec<i64> = (1000000000000i64..1000000000040).collect();
        let want: Vec<i64> = vec![
            28, 11, 16, 4, 25, 7, 29, 26, 9, 17, 30, 13, 33, 35, 23, 24, 3, 19, 15, 12, 39, 22, 32, 18, 0, 6, 21, 38, 2, 34, 10,
            36, 27, 5, 37, 8, 31, 1, 20, 14,
        ]
        .into_iter()
        .map(|x| 1000000000000 + x)
        .collect();
        assert_eq!(apply(&keys), want);
    }
}
