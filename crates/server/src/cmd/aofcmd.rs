//! Background persistence commands. With several shards the router serves BGSAVE and
//! BGREWRITEAOF itself (`Router::bg_job`): these handlers only run on a single-shard server.

use super::{Ctx, Effect};
use crate::persist::job;
use bytes::Bytes;
use resp::RespWrite;

/// BGREWRITEAOF: the snapshot of the shard becomes the new AOF base (stage 10). The new incr
/// file is created and listed in the manifest here; the shard starts after the command.
pub fn bgrewriteaof(ctx: &mut Ctx, _argv: &[Bytes]) {
    match job::prepare_rewrite(1) {
        Ok(Some(mut t)) => ctx
            .effects
            .push(Effect::StartSnapshot(t.pop().expect("one shard"))),
        Ok(None) => eprintln!("rudis: BGREWRITEAOF ignored: appendonly is off"),
        Err(e) => return ctx.out.error(&e),
    }
    ctx.out
        .simple("Background append only file rewriting started");
}

/// BGSAVE [SCHEDULE]: snapshot in the background (stage 10).
pub fn bgsave(ctx: &mut Ctx, argv: &[Bytes]) {
    if argv.len() > 2 || (argv.len() == 2 && !argv[1].eq_ignore_ascii_case(b"SCHEDULE")) {
        return ctx.out.error("ERR syntax error");
    }
    match job::prepare_save(1) {
        Ok(mut t) => {
            ctx.effects
                .push(Effect::StartSnapshot(t.pop().expect("one shard")));
            ctx.out.simple("Background saving started");
        }
        Err(e) => ctx.out.error(&e),
    }
}

/// LASTSAVE: unix time of the last successful SAVE / BGSAVE.
pub fn lastsave(ctx: &mut Ctx, _argv: &[Bytes]) {
    ctx.out.int(job::lastsave());
}
