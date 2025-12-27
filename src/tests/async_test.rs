use std::{cell::RefCell, io::{Read, Write}, os::{fd::AsRawFd, unix::net::UnixStream}, rc::Rc, sync::{Arc, Mutex, mpsc::{self, Sender}}, task::{Poll, Waker}, thread::{self, Thread}, time::{Duration, Instant}};

use crate::{executor::Executor, reactor::{InterestType, Reactor}};


#[derive(Debug)]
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


#[test]
pub fn timer_interleaving() { 
    let reactor = Rc::new(RefCell::new(Reactor::new().unwrap()));
    let mut executor = Executor::new_with_reactor(Rc::clone(&reactor), 20);
    //let mut handles = vec![];
    // for i in 0..3 { 
    //     let (mut reader, writer) = UnixStream::pair()?;
    //     let reader_task = ReaderTask { reader, reactor: Rc::clone(&reactor),data: vec![0u8; 1024]};  
    // }
    for i in 0..5 { 
        let timer_task = TimerTask::new(2000 * (i as u64), Rc::clone(&reactor));
        let _ =  executor.spawn(async move { 
            let _ = timer_task.await;
        });
    }   
    executor.run();
}

struct WriterTask { 
    pipe: UnixStream,
    data : Vec<u8>,
    reactor: Rc<RefCell<Reactor>>,
}

impl Future for WriterTask { 
    type Output = std::io::Result<()>;
    
    fn poll(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<Self::Output> {
        let data = self.data.clone();
        match self.pipe.write(&data) {
            Ok(n) if n == data.len() => Poll::Ready(Ok(())),
            Ok(_n) => { 
                self.reactor.borrow_mut().register_interest(self.pipe.as_raw_fd(), 
                InterestType::Write, cx);
                Poll::Pending
            },
            Err(err) => Poll::Ready(Err(err)),
        }
    }
}
//#[test]
pub fn test_concurrent_reader_writer() { 
    let reactor = Rc::new(RefCell::new(Reactor::new().unwrap()));
    let mut executor = Executor::new_with_reactor(reactor.clone(), 20);
    let (reader, writer) = UnixStream::pair().unwrap();
    let writer_task = WriterTask { 
        pipe: writer,
        data: b"hello there".to_vec(),
        reactor: reactor.clone()
    };
    let _ = executor.spawn(async move { 
        match writer_task.await { 
            Ok(_) => println!("tasks have been written"),
            Err(err) => println!("error writing bytes {err:?}")
        }
    });
    executor.run();
}