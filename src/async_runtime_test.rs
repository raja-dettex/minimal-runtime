use std::io::{Read, Write};
use std::os::fd::AsRawFd;
use std::sync::{mpsc, Arc, Mutex};
use std::task::{Poll, Waker};
use std::thread;
use std::time::{Duration, Instant};
use std::{cell::RefCell, os::unix::net::UnixStream, rc::Rc};
use std::future::Future;
use std::iter::Iterator;

use crate::executor::{self, Executor};
use crate::reactor::{InterestType, Reactor};
pub struct PipeReader { 
    reader: UnixStream,
    reactor: Rc<RefCell<Reactor>>
}

impl Future for PipeReader {
    type Output = std::io::Result<Vec<u8>>;

    fn poll(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<Self::Output> {
        let mut buffer = vec![0u8; 1024];
        self.reactor.borrow_mut().register_interest(self.reader.as_raw_fd(), InterestType::Read, cx);
        match self.reader.read(&mut buffer) {
            Ok(0) => Poll::Ready(Ok(vec![])),
            Ok(n) => Poll::Ready(Ok(buffer[..n].to_vec())),
            Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => Poll::Pending,
            Err(err) => Poll::Ready(Err(err))
        }
    }
}
pub struct ReaderTask { 
    reader: UnixStream,
    reactor: Rc<RefCell<Reactor>>,
    data: Vec<u8>
}

pub struct WriterTask { 
    writer: UnixStream,
    reactor: Rc<RefCell<Reactor>>,
    data: Vec<u8>
}

pub struct TimerTask { 
    wake_at: Instant,
    done: bool,
    reactor: Rc<RefCell<Reactor>> ,
    waker: Arc<Mutex<Option<Waker>>>
}

impl TimerTask { 
    pub fn new(seconds_millis: u64, reactor: Rc<RefCell<Reactor>>) -> Self { 
        Self { wake_at: Instant::now() + Duration::from_millis(seconds_millis), done: false, reactor, waker: Arc::new(Mutex::new(None))}
    }
}

impl Future for TimerTask {
    type Output = ();

    fn poll(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<Self::Output> {
        println!("polling timer task");
        let instant = Instant::now();
        if self.done { 
            println!("here done");
            return Poll::Ready(())
        }
        if instant >= self.wake_at  {
            println!("clock has ticked already"); 
            self.done = true;
            return Poll::Ready(());
        }
        self.reactor.borrow_mut().register_timer(self.wake_at, cx);
        Poll::Pending
    }
}


impl Future for ReaderTask {
    type Output = Vec<u8>;

    fn poll(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<Self::Output> {
        let mut buf = vec![0u8; 1024];
        match self.reader.read(&mut buf) {
                Ok(0) => Poll::Ready(self.data.clone()),
                Ok(n) => {
                    self.data.extend_from_slice(&buf[..n]);
                    Poll::Pending
                }
                Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    self.reactor.borrow_mut().register_interest(
                        self.reader.as_raw_fd(),
                        InterestType::Read,
                        cx,
                    );
                    Poll::Pending
                }
                Err(_) => Poll::Ready(self.data.clone()),
            }
    }
}

impl std::future::Future for WriterTask {
        type Output = ();

        fn poll(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> Poll<Self::Output> {
            let data = self.data.clone();
            match self.writer.write(&data) {
                Ok(n) if n == self.data.len() => Poll::Ready(()),
                Ok(_n) => { 
                     self.reactor.borrow_mut().register_interest(
                        self.writer.as_raw_fd(),
                        InterestType::Write,
                        cx,
                    );
                    Poll::Pending
                } ,
                Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    
                    self.reactor.borrow_mut().register_interest(
                        self.writer.as_raw_fd(),
                        InterestType::Write,
                        cx,
                    );
                    Poll::Pending
                }
                Err(_) => Poll::Ready(()),
            }
        }
    }

//#[test]
pub fn basic_test() -> std::io::Result<()> { 
    let reactor = Rc::new(RefCell::new(Reactor::new().unwrap()));
    let mut executor = Executor::new_with_reactor(Rc::clone(&reactor));
    let (mut reader, mut writer) = UnixStream::pair()?;
    executor.spawn(async move { 
        let pipe_reader = PipeReader { reader, reactor: Rc::clone(&reactor)};
        match pipe_reader.await {
            Ok(bytes) => println!("bytes read {bytes:?}"),
            Err(err) => eprintln!("error reading bytes : {err:?}")
        }
    });
    let _ = writer.write_all(b"hello there:").unwrap();
    executor.run();
    println!("hello");
    Ok(())
}

//#[test]
pub fn timer_interleaving() { 
    let reactor = Rc::new(RefCell::new(Reactor::new().unwrap()));
    let mut executor = Executor::new_with_reactor(Rc::clone(&reactor));
    //let mut handles = vec![];
    // for i in 0..3 { 
    //     let (mut reader, writer) = UnixStream::pair()?;
    //     let reader_task = ReaderTask { reader, reactor: Rc::clone(&reactor),data: vec![0u8; 1024]};  
    // }
    for i in 0..5 { 
        let timer_task = TimerTask::new(2000 * (i as u64 + 1), Rc::clone(&reactor));
        executor.spawn(async move { 
            let _ = timer_task.await;
        });
    }
    executor.run();
}

#[test]
pub fn concurrent_task_submission() { 
    let reactor = Rc::new(RefCell::new(Reactor::new().unwrap()));
    let executor = Executor::new_with_reactor(reactor);
    let (tx, rx) : (mpsc::Sender<Box<dyn FnOnce(&mut Executor) + Send>>, mpsc::Receiver<_>) = mpsc::channel();
    let mut handles = vec![];
    for i in 0..5 { 
        let tx_clone = tx.clone();
        handles.push(thread::spawn(move || {
            let delay = 1000 * (i + 1);
            let _ = tx_clone.send(Box::new(move |executor: &mut Executor| { 
                let timer_task = TimerTask::new(delay, Rc::clone(&executor.reactor));
                executor.spawn(async move { 
                    timer_task.await;
                });
            }));
        }));
        
    };
    drop(tx);
    let _ = handles.into_iter().map(|handle| handle.join());
    executor.run();
}