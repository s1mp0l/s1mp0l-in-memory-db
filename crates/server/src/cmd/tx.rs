//! MULTI / EXEC / DISCARD / WATCH / UNWATCH / RESET. Queueing and EXEC itself live in
//! `run_command` (they need the command table and every database); these handlers only switch
//! client state.

use super::{Ctx, MultiState};
use bytes::Bytes;
use resp::RespWrite;

pub fn multi(ctx: &mut Ctx, _argv: &[Bytes]) {
    if ctx.client.multi.is_some() {
        return ctx.out.error("ERR MULTI calls can not be nested");
    }
    ctx.client.multi = Some(MultiState::default());
    ctx.out.simple("OK");
}

/// Never called: `run_command` handles EXEC before dispatching to a handler.
pub fn exec_outside_dispatch(ctx: &mut Ctx, _argv: &[Bytes]) {
    ctx.out.error("ERR EXEC without MULTI");
}

/// Drop every WATCH of the client (the databases may be any of the 16).
fn unwatch_ctx(ctx: &mut Ctx) {
    let id = ctx.client.id;
    for (i, k) in std::mem::take(&mut ctx.client.watched) {
        if let Some(db) = ctx.db_at(i) {
            db.unwatch(&k, id);
        }
    }
}

pub fn discard(ctx: &mut Ctx, _argv: &[Bytes]) {
    if ctx.client.multi.take().is_none() {
        return ctx.out.error("ERR DISCARD without MULTI");
    }
    unwatch_ctx(ctx);
    ctx.out.simple("OK");
}

pub fn watch(ctx: &mut Ctx, argv: &[Bytes]) {
    if ctx.client.multi.is_some() {
        return ctx.out.error("ERR WATCH inside MULTI is not allowed");
    }
    let (db, id) = (ctx.client.db, ctx.client.id);
    for k in &argv[1..] {
        if !ctx.client.watched.iter().any(|(d, w)| *d == db && w == k) {
            ctx.db.watch(k, id);
            ctx.client.watched.push((db, k.clone()));
        }
    }
    ctx.out.simple("OK");
}

pub fn unwatch(ctx: &mut Ctx, _argv: &[Bytes]) {
    unwatch_ctx(ctx);
    ctx.out.simple("OK");
}

/// RESET: leave MULTI, drop watches and subscriptions, select db 0, forget the name.
pub fn reset(ctx: &mut Ctx, _argv: &[Bytes]) {
    ctx.client.multi = None;
    unwatch_ctx(ctx);
    ctx.pubsub.remove_client(ctx.client);
    ctx.client.db = 0;
    ctx.client.name = None;
    ctx.client.resp3 = false;
    ctx.out.simple("RESET");
}
