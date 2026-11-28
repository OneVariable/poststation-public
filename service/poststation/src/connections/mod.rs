use std::{convert::Infallible, future::Future};

use postcard_rpc::server::WireSpawn;

pub mod sim;
pub mod sim2;
pub mod usb;

/// Spawn a task using tokio
pub fn stopper_spawn<Sp, F>(_sp: &Sp, fut: F) -> Result<(), Sp::Error>
where
    Sp: WireSpawn<Error = Infallible, Info = ()>,
    F: Future<Output = ()> + 'static + Send,
{
    crate::stopper::spawn(fut);
    Ok(())
}
