//! Pub/Sub: SUBSCRIBE, UNSUBSCRIBE, PSUBSCRIBE, PUNSUBSCRIBE, PUBLISH, PUBSUB.
//! The handler never writes to another connection: PUBLISH returns `Effect::Send` per receiver
//! and the event loop appends the message to their output buffers.

use super::{ClientState, Ctx, Effect, wrong_args};
use crate::glob::glob_match;
use bytes::{Bytes, BytesMut};
use resp::RespWrite;
use std::collections::HashMap;

/// Global subscription tables: channel -> clients, pattern -> clients.
#[derive(Default)]
pub struct PubSub {
    channels: HashMap<Bytes, Vec<usize>>,
    patterns: HashMap<Bytes, Vec<usize>>,
}

fn add(map: &mut HashMap<Bytes, Vec<usize>>, k: &Bytes, id: usize) {
    map.entry(k.clone()).or_default().push(id);
}

fn del(map: &mut HashMap<Bytes, Vec<usize>>, k: &[u8], id: usize) {
    if let Some(v) = map.get_mut(k) {
        v.retain(|&c| c != id);
        if v.is_empty() {
            map.remove(k);
        }
    }
}

impl PubSub {
    /// Forget every subscription of the client (disconnect, RESET).
    pub fn remove_client(&mut self, client: &mut ClientState) {
        for ch in std::mem::take(&mut client.subscriptions) {
            del(&mut self.channels, &ch, client.id);
        }
        for p in std::mem::take(&mut client.patterns) {
            del(&mut self.patterns, &p, client.id);
        }
    }

    pub fn num_channels(&self) -> usize {
        self.channels.len()
    }

    pub fn num_patterns(&self) -> usize {
        self.patterns.len()
    }

    /// Forget a client by id only (a slow subscriber dropped by its shard).
    pub fn remove_id(&mut self, id: usize) {
        for map in [&mut self.channels, &mut self.patterns] {
            map.retain(|_, v| {
                v.retain(|&c| c != id);
                !v.is_empty()
            });
        }
    }

    /// Channels with at least one subscriber matching `pat` (all with `None`).
    pub fn channel_names(&self, pat: Option<&[u8]>) -> Vec<Bytes> {
        self.channels
            .keys()
            .filter(|c| pat.is_none_or(|p| glob_match(p, c)))
            .cloned()
            .collect()
    }

    pub fn pattern_names(&self) -> Vec<Bytes> {
        self.patterns.keys().cloned().collect()
    }

    /// Subscribers of `channel` (PUBSUB NUMSUB).
    pub fn numsub(&self, channel: &[u8]) -> usize {
        self.channels.get(channel).map_or(0, |v| v.len())
    }

    /// Messages for every receiver of `msg` on `channel`.
    pub fn publish(&self, channel: &[u8], msg: &[u8], effects: &mut Vec<Effect>) -> usize {
        let mut n = 0;
        if let Some(ids) = self.channels.get(channel) {
            let mut b = BytesMut::new();
            b.array_len(3);
            b.bulk(b"message");
            b.bulk(channel);
            b.bulk(msg);
            let data = b.freeze();
            for &client in ids {
                effects.push(Effect::Send {
                    client,
                    data: data.clone(),
                });
            }
            n += ids.len();
        }
        for (pat, ids) in &self.patterns {
            if !glob_match(pat, channel) {
                continue;
            }
            let mut b = BytesMut::new();
            b.array_len(4);
            b.bulk(b"pmessage");
            b.bulk(pat);
            b.bulk(channel);
            b.bulk(msg);
            let data = b.freeze();
            for &client in ids {
                effects.push(Effect::Send {
                    client,
                    data: data.clone(),
                });
            }
            n += ids.len();
        }
        n
    }
}

/// `*3 <kind> <name> <count>`, the confirmation sent for every (un)subscribed channel.
fn confirm(out: &mut BytesMut, kind: &[u8], name: Option<&[u8]>, count: usize) {
    out.array_len(3);
    out.bulk(kind);
    match name {
        Some(n) => out.bulk(n),
        None => out.null(),
    }
    out.int(count as i64);
}

pub fn subscribe(ctx: &mut Ctx, argv: &[Bytes]) {
    let id = ctx.client.id;
    for ch in &argv[1..] {
        if ctx.client.subscriptions.insert(ch.clone()) {
            add(&mut ctx.pubsub.channels, ch, id);
        }
        confirm(ctx.out, b"subscribe", Some(ch), ctx.client.sub_count());
    }
}

pub fn psubscribe(ctx: &mut Ctx, argv: &[Bytes]) {
    let id = ctx.client.id;
    for p in &argv[1..] {
        if !ctx.client.patterns.contains(p) {
            ctx.client.patterns.push(p.clone());
            add(&mut ctx.pubsub.patterns, p, id);
        }
        confirm(ctx.out, b"psubscribe", Some(p), ctx.client.sub_count());
    }
}

pub fn unsubscribe(ctx: &mut Ctx, argv: &[Bytes]) {
    let id = ctx.client.id;
    let names: Vec<Bytes> = if argv.len() > 1 {
        argv[1..].to_vec()
    } else {
        ctx.client.subscriptions.iter().cloned().collect()
    };
    if names.is_empty() {
        return confirm(ctx.out, b"unsubscribe", None, ctx.client.sub_count());
    }
    for ch in names {
        if ctx.client.subscriptions.remove(&ch) {
            del(&mut ctx.pubsub.channels, &ch, id);
        }
        confirm(ctx.out, b"unsubscribe", Some(&ch), ctx.client.sub_count());
    }
}

pub fn punsubscribe(ctx: &mut Ctx, argv: &[Bytes]) {
    let id = ctx.client.id;
    let names: Vec<Bytes> = if argv.len() > 1 {
        argv[1..].to_vec()
    } else {
        ctx.client.patterns.clone()
    };
    if names.is_empty() {
        return confirm(ctx.out, b"punsubscribe", None, ctx.client.sub_count());
    }
    for p in names {
        if let Some(i) = ctx.client.patterns.iter().position(|x| *x == p) {
            ctx.client.patterns.remove(i);
            del(&mut ctx.pubsub.patterns, &p, id);
        }
        confirm(ctx.out, b"punsubscribe", Some(&p), ctx.client.sub_count());
    }
}

pub fn publish(ctx: &mut Ctx, argv: &[Bytes]) {
    let n = ctx.pubsub.publish(&argv[1], &argv[2], &mut ctx.effects);
    ctx.out.int(n as i64);
}

/// PUBSUB CHANNELS [pattern] | NUMSUB [channel ...] | NUMPAT | SHARDCHANNELS | SHARDNUMSUB
pub fn pubsub(ctx: &mut Ctx, argv: &[Bytes]) {
    let sub = &argv[1];
    if sub.eq_ignore_ascii_case(b"CHANNELS") || sub.eq_ignore_ascii_case(b"SHARDCHANNELS") {
        if argv.len() > 3 {
            return wrong_args(ctx.out, "pubsub|channels");
        }
        // Sharded pub/sub is not implemented: no shard channels.
        let shard = sub.eq_ignore_ascii_case(b"SHARDCHANNELS");
        let names: Vec<&Bytes> = ctx
            .pubsub
            .channels
            .keys()
            .filter(|c| !shard && argv.get(2).is_none_or(|p| glob_match(p, c)))
            .collect();
        ctx.out.array_len(names.len());
        for c in names {
            ctx.out.bulk(c);
        }
    } else if sub.eq_ignore_ascii_case(b"NUMSUB") || sub.eq_ignore_ascii_case(b"SHARDNUMSUB") {
        let shard = sub.eq_ignore_ascii_case(b"SHARDNUMSUB");
        ctx.out.array_len((argv.len() - 2) * 2);
        for c in &argv[2..] {
            ctx.out.bulk(c);
            let n = if shard {
                0
            } else {
                ctx.pubsub.channels.get(c).map_or(0, |v| v.len())
            };
            ctx.out.int(n as i64);
        }
    } else if sub.eq_ignore_ascii_case(b"NUMPAT") {
        if argv.len() != 2 {
            return wrong_args(ctx.out, "pubsub|numpat");
        }
        ctx.out.int(ctx.pubsub.patterns.len() as i64);
    } else {
        ctx.out.error(&format!(
            "ERR unknown subcommand '{}'. Try PUBSUB HELP.",
            String::from_utf8_lossy(sub).replace(['\r', '\n'], " ")
        ));
    }
}
