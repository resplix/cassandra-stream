//! Plan Murmur3 ranges from an explicit ring inventory supplied by the caller.

use std::{collections::BTreeMap, num::NonZeroU16};

use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RingNode {
    /// Stable node identifier, normally the Cassandra host ID.
    pub id: String,
    /// Vnode tokens assigned to this node in the caller's ring inventory.
    pub tokens: Vec<i64>,
}

/// A Cassandra token interval `(start_exclusive, end_inclusive]`.
/// Equal endpoints denote the full ring.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct TokenRange {
    pub start_exclusive: i64,
    pub end_inclusive: i64,
}

impl TokenRange {
    pub fn contains(self, token: i64) -> bool {
        if self.start_exclusive < self.end_inclusive {
            self.start_exclusive < token && token <= self.end_inclusive
        } else {
            self.start_exclusive < token || token <= self.end_inclusive
        }
    }

    /// Divide a range into nonempty intervals of nearly equal token width.
    /// Token width is independent of row count.
    pub fn split_evenly(self, parts: NonZeroU16) -> Result<Vec<Self>> {
        let parts = u128::from(parts.get());
        let ring = 1_u128 << 64;
        let position = |token: i64| (i128::from(token) - i128::from(i64::MIN)) as u128;
        let start = position(self.start_exclusive);
        let end = position(self.end_inclusive);
        let width = if start < end {
            end - start
        } else {
            ring + end - start
        };
        ensure!(
            parts <= width,
            "range has fewer tokens than requested parts"
        );
        let boundary = |index| {
            let position = (start + width * index / parts) % ring;
            (position as i128 + i128::from(i64::MIN)) as i64
        };
        Ok((0..parts)
            .map(|index| Self {
                start_exclusive: boundary(index),
                end_inclusive: boundary(index + 1),
            })
            .collect())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OwnedRange {
    pub range: TokenRange,
    /// Owner of the right-hand vnode token. Replica endpoints depend on the keyspace.
    pub owner: String,
}

/// Return the vnode ownership intervals in ascending order by right endpoint.
/// The caller supplies the complete, current Murmur3 ring.
pub fn plan_token_ranges(nodes: &[RingNode]) -> Result<Vec<OwnedRange>> {
    let mut owners = BTreeMap::new();
    let mut ids = std::collections::BTreeSet::new();
    for node in nodes {
        ensure!(
            !node.id.is_empty() && ids.insert(&node.id),
            "empty or duplicate ring node ID"
        );
        ensure!(
            !node.tokens.is_empty(),
            "ring node {} has no tokens",
            node.id
        );
        for &token in &node.tokens {
            ensure!(
                owners.insert(token, &node.id).is_none(),
                "duplicate vnode token {token}"
            );
        }
    }
    let mut previous = *owners
        .last_key_value()
        .ok_or_else(|| anyhow::anyhow!("empty ring"))?
        .0;
    Ok(owners
        .into_iter()
        .map(|(token, owner)| {
            let range = TokenRange {
                start_exclusive: previous,
                end_inclusive: token,
            };
            previous = token;
            OwnedRange {
                range,
                owner: owner.clone(),
            }
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wraps_once_and_preserves_single_node_ownership() -> Result<()> {
        let plan = plan_token_ranges(&[
            RingNode {
                id: "later".into(),
                tokens: vec![7],
            },
            RingNode {
                id: "earlier".into(),
                tokens: vec![-10, 5],
            },
        ])?;
        assert_eq!(plan[0].owner, "earlier");
        for token in [i64::MIN, -10, -9, 5, 6, 7, 8, i64::MAX] {
            assert_eq!(
                plan.iter()
                    .filter(|range| range.range.contains(token))
                    .count(),
                1
            );
        }
        let single = plan_token_ranges(&[RingNode {
            id: "only".into(),
            tokens: vec![0],
        }])?;
        let parts = single[0].range.split_evenly(NonZeroU16::new(3).unwrap())?;
        assert_eq!(parts.last().unwrap().end_inclusive, 0);
        for token in [i64::MIN, -1, 0, 1, i64::MAX] {
            assert_eq!(
                parts.iter().filter(|range| range.contains(token)).count(),
                1
            );
        }
        assert!(
            plan_token_ranges(&[RingNode {
                id: "duplicate".into(),
                tokens: vec![1, 1]
            }])
            .is_err()
        );
        Ok(())
    }
}
