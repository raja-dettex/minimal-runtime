use std::{cell::RefCell, io::{Read, Write}, os::unix::net::UnixStream, rc::Rc, task::Poll};

use crate::{executor::Executor, reactor::Reactor};

pub mod task_queue;
pub mod executor;
pub mod reactor;
pub mod waker;

// tests
pub mod tests;


pub struct PipeReader { 
    reader: UnixStream,
    reactor: Rc<RefCell<Reactor>>
}

impl Future for PipeReader {
    type Output = std::io::Result<Vec<u8>>;

    fn poll(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<Self::Output> {
        let mut buf = vec![0u8; 4096];
        match self.reader.read(&mut buf) {
            Ok(0) => Poll::Ready(Ok(vec![])),
            Ok(n) => Poll::Ready(Ok(buf[..n].to_vec())),
            Err(err)  if err.kind() == std::io::ErrorKind::WouldBlock => Poll::Pending,
            Err(err) => Poll::Ready(Err(err))
        }
    }
}
    

fn main() -> std::io::Result<()> {

    let reactor = Rc::new(RefCell::new(Reactor::new().unwrap()));
    let mut executor = Executor::new_with_reactor(reactor.clone());
    let (reader,mut writer) = UnixStream::pair()?;
    let pipe_reader = PipeReader { reader, reactor};
    executor.spawn(async move {     
        match pipe_reader.await {
            Ok(mut bytes) => unsafe { println!("bytes read: {:?}", String::from_utf8_lossy(&bytes)) },
            Err(err) => println!("error reading bytes {err:?}"),
        } 
    });
    writer.write_all(b"hell there")?;

    executor.run();
    Ok(())
}
