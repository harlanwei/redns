// Copyright (C) 2026, Harlan Wei
//
// This file is part of redns.
//
// redns is free software: you can redistribute it and/or modify
// it under the terms of the GNU General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// redns is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with this program.  If not, see <https://www.gnu.org/licenses/>.

//! Built-in sequence actions and constant matchers.

use crate::context::Context;
use crate::plugin::{Matcher, PluginResult, RecursiveExecutable};
use crate::sequence::ChainWalker;
use async_trait::async_trait;
use hickory_proto::op::{Message, OpCode, ResponseCode};

// ── Flow-control actions ──────────────────────────────────────────

/// Stops execution (drops the remaining chain walker).
pub struct ActionAccept;

#[async_trait]
impl RecursiveExecutable for ActionAccept {
    async fn exec_recursive(&self, ctx: &mut Context, _next: ChainWalker) -> PluginResult<()> {
        // Mark the context so an enclosing sequence stops as well; dropping
        // `next` alone only stops the current chain.
        ctx.accept();
        Ok(())
    }
}

/// Sets a response with the configured rcode and stops execution.
pub struct ActionReject {
    rcode: ResponseCode,
}

impl ActionReject {
    pub fn from_str_args(s: &str) -> PluginResult<Self> {
        let s = s.trim();
        let rcode = if s.is_empty() {
            ResponseCode::Refused
        } else {
            let value =
                s.parse::<u16>()
                    .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> {
                        format!("reject expects an integer rcode, got '{}': {}", s, e).into()
                    })?;
            value.into()
        };
        Ok(Self { rcode })
    }
}

#[async_trait]
impl RecursiveExecutable for ActionReject {
    async fn exec_recursive(&self, ctx: &mut Context, _next: ChainWalker) -> PluginResult<()> {
        // DNS responses must echo the question section. Without it, resolvers
        // such as systemd-resolved reject the reply as malformed and retry.
        let question = ctx.question().cloned();
        let mut resp = Message::response(ctx.query().id, OpCode::Query);
        if let Some(q) = question {
            resp.add_query(q);
        }
        resp.metadata.response_code = self.rcode;
        ctx.set_response(Some(resp));
        // `reject` also terminates the whole query, including enclosing
        // named sequences.
        ctx.accept();
        Ok(())
    }
}

use std::sync::Arc;

/// Skips the rest of the current chain and returns to the `jump_back` point.
pub struct ActionReturn;

#[async_trait]
impl RecursiveExecutable for ActionReturn {
    async fn exec_recursive(&self, ctx: &mut Context, next: ChainWalker) -> PluginResult<()> {
        if let Some(mut jb) = next.into_jump_back() {
            return jb.exec_next(ctx).await;
        }
        Ok(())
    }
}

/// Transfers execution to a target chain, saving a return point.
pub struct ActionJump {
    pub target: Arc<[crate::sequence::ChainNode]>,
}

#[async_trait]
impl RecursiveExecutable for ActionJump {
    async fn exec_recursive(&self, ctx: &mut Context, next: ChainWalker) -> PluginResult<()> {
        let mut walker = ChainWalker::new(Arc::clone(&self.target), Some(Box::new(next)));
        walker.exec_next(ctx).await
    }
}

/// Transfers execution to a target chain, **without** saving a return point.
pub struct ActionGoto {
    pub target: Arc<[crate::sequence::ChainNode]>,
}

#[async_trait]
impl RecursiveExecutable for ActionGoto {
    async fn exec_recursive(&self, ctx: &mut Context, _next: ChainWalker) -> PluginResult<()> {
        let mut walker = ChainWalker::new(Arc::clone(&self.target), None);
        walker.exec_next(ctx).await
    }
}

// ── Constant matchers ─────────────────────────────────────────────

/// Always returns `true`.
pub struct MatchAlwaysTrue;
impl Matcher for MatchAlwaysTrue {
    fn match_ctx(&self, _ctx: &Context) -> PluginResult<bool> {
        Ok(true)
    }
}

/// Always returns `false`.
pub struct MatchAlwaysFalse;
impl Matcher for MatchAlwaysFalse {
    fn match_ctx(&self, _ctx: &Context) -> PluginResult<bool> {
        Ok(false)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::context::Context;
    use crate::plugin::Executable;
    use crate::sequence::{ChainNode, NodeExecutor, Sequence};
    use hickory_proto::op::{Message, MessageType, OpCode, Query};
    use hickory_proto::rr::{Name, RecordType};

    fn make_query() -> Message {
        let mut msg = Message::new(1, MessageType::Query, OpCode::Query);
        msg.add_query({
            let mut q = Query::new();
            q.set_name(Name::from_ascii("example.com.").unwrap())
                .set_query_type(RecordType::A);
            q
        });
        msg
    }

    struct MarkSetter(u32);
    #[async_trait]
    impl Executable for MarkSetter {
        async fn exec(&self, ctx: &mut Context) -> PluginResult<()> {
            ctx.set_mark(self.0);
            Ok(())
        }
    }

    #[tokio::test]
    async fn accept_stops_chain() {
        let chain = vec![
            ChainNode {
                label: "test".into(),
                matchers: vec![],
                executor: NodeExecutor::Recursive(Box::new(ActionAccept)),
            },
            ChainNode {
                label: "test".into(),
                matchers: vec![],
                executor: NodeExecutor::Simple(Box::new(MarkSetter(1))),
            },
        ];
        let seq = Sequence::new(chain);
        let mut ctx = Context::new(make_query());
        seq.exec(&mut ctx).await.unwrap();
        assert!(!ctx.has_mark(1)); // never reached
        assert!(ctx.is_accepted());
    }

    #[tokio::test]
    async fn accept_inside_named_sequence_stops_the_outer_chain() {
        let inner = Sequence::new(vec![
            ChainNode {
                label: "accept".into(),
                matchers: vec![],
                executor: NodeExecutor::Recursive(Box::new(ActionAccept)),
            },
            ChainNode {
                label: "inner-after-accept".into(),
                matchers: vec![],
                executor: NodeExecutor::Simple(Box::new(MarkSetter(1))),
            },
        ]);
        let outer = Sequence::new(vec![
            ChainNode {
                label: "inner-sequence".into(),
                matchers: vec![],
                executor: NodeExecutor::Simple(Box::new(inner)),
            },
            ChainNode {
                label: "outer-after-accept".into(),
                matchers: vec![],
                executor: NodeExecutor::Simple(Box::new(MarkSetter(2))),
            },
        ]);

        let mut ctx = Context::new(make_query());
        outer.exec(&mut ctx).await.unwrap();
        assert!(!ctx.has_mark(1), "inner sequence continued after accept");
        assert!(
            !ctx.has_mark(2),
            "outer sequence continued after nested accept"
        );
    }

    #[tokio::test]
    async fn reject_sets_response() {
        let chain = vec![ChainNode {
            label: "test".into(),
            matchers: vec![],
            executor: NodeExecutor::Recursive(Box::new(ActionReject::from_str_args("").unwrap())),
        }];
        let seq = Sequence::new(chain);
        let mut ctx = Context::new(make_query());
        seq.exec(&mut ctx).await.unwrap();
        let resp = ctx.response().expect("should have response");
        assert_eq!(resp.response_code, ResponseCode::Refused);
        assert_eq!(resp.queries.len(), 1);
        assert_eq!(resp.queries[0].name().to_ascii(), "example.com.");
        assert_eq!(resp.queries[0].query_type(), RecordType::A);
    }

    #[tokio::test]
    async fn reject_uses_explicit_rcode() {
        let chain = vec![ChainNode {
            label: "test".into(),
            matchers: vec![],
            executor: NodeExecutor::Recursive(Box::new(ActionReject::from_str_args("3").unwrap())),
        }];
        let seq = Sequence::new(chain);
        let mut ctx = Context::new(make_query());
        seq.exec(&mut ctx).await.unwrap();
        let resp = ctx.response().expect("should have response");
        assert_eq!(u16::from(resp.response_code), 3);
        assert_eq!(resp.queries.len(), 1);
    }

    #[tokio::test]
    async fn reject_zero_is_valid_nodata() {
        let chain = vec![ChainNode {
            label: "test".into(),
            matchers: vec![],
            executor: NodeExecutor::Recursive(Box::new(ActionReject::from_str_args("0").unwrap())),
        }];
        let seq = Sequence::new(chain);
        let mut ctx = Context::new(make_query());
        seq.exec(&mut ctx).await.unwrap();
        let resp = ctx.response().expect("should have response");
        assert_eq!(resp.response_code, ResponseCode::NoError);
        assert!(resp.answers.is_empty());
        assert_eq!(resp.queries.len(), 1);
        assert_eq!(resp.queries[0].name().to_ascii(), "example.com.");
    }

    #[test]
    fn reject_rejects_non_integer_args() {
        assert!(ActionReject::from_str_args("not-an-int").is_err());
    }

    #[tokio::test]
    async fn always_true_and_false_matchers() {
        assert!(
            MatchAlwaysTrue
                .match_ctx(&Context::new(make_query()))
                .unwrap()
        );
        assert!(
            !MatchAlwaysFalse
                .match_ctx(&Context::new(make_query()))
                .unwrap()
        );
    }
}
