//! AOF administration commands.

use super::{Ctx, Effect};
use bytes::Bytes;
use resp::RespWrite;

/// BGREWRITEAOF: the event loop runs the (pausing) rewrite after the handler returns.
pub fn bgrewriteaof(ctx: &mut Ctx, _argv: &[Bytes]) {
    ctx.effects.push(Effect::RewriteAof);
    ctx.out
        .simple("Background append only file rewriting started");
}
