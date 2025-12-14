use std::{cell::RefCell, rc::Rc, sync::Mutex, task::Context};

use crate::{reactor::{Event, Reactor}, task_queue::{self, Task, TaskQueue}, waker::TaskWaker};

pub struct Executor {
    pub task_queue: Rc<RefCell<TaskQueue>>,
    pub reactor: Rc<RefCell<Reactor>>,
    clock: Mutex<usize>    
}


impl Executor  {
    pub fn new() -> Self {
        let reactor = Reactor::new().unwrap();
        Self { 
            task_queue: Rc::new(RefCell::new(TaskQueue::new())),
            reactor: Rc::new(RefCell::new(reactor)),
            clock: Mutex::new(0)
        }
    }

    pub fn new_with_reactor(reactor: Rc<RefCell<Reactor>>) -> Self {
        Self { 
            task_queue: Rc::new(RefCell::new(TaskQueue::new())),
            reactor,
            clock: Mutex::new(0)
        }
    }

    pub fn spawn<F>(&mut self, fut: F) 
    where F: Future<Output = ()> + 'static
    {
        let task = Task {
            id: *self.clock.lock().unwrap(),
            future: RefCell::new(Box::pin(fut))
        };
        *self.clock.lock().unwrap() += 1;
        let _ = self.task_queue.borrow_mut().sender.send(Rc::new(task));
        // and wait for the reactor to notify
        let _ = self.reactor.borrow_mut().notify().unwrap();
    }


    pub fn run(&self) {
        loop {
            self.task_queue.borrow_mut().recv();    
            loop {
                let task = if let Some(task) = self.task_queue.borrow_mut().pop() {
                    task
                } else {
                    break;
                };
                // compose a waker 
                let waker = TaskWaker::new(task.clone(), self.task_queue.borrow().sender.clone());
                let mut context = Context::from_waker(&waker);
                match task.future.borrow_mut().as_mut().poll(&mut context) {
                     std::task::Poll::Ready(_output) => {
                        println!(
                            "The future for task {} has completed and returned on thread {:?}",
                            task.id,
                            std::thread::current().id()
                        );
                    }
                    std::task::Poll::Pending => {
                        println!(
                            "The future for task {} is pending on thread {:?}",
                            task.id,
                            std::thread::current().id()
                        );
                    }
                }
            }
            self.task_queue.borrow_mut().recv();
            // check wheather the tasks are waiting on i/o events 
            // or there is anything in the task queue
            if !self.reactor.borrow().waiting_on_events() && self.task_queue.borrow().is_empty() {
                println!("not waiting on events and queue is drained");
                break;
            }
            // if their are i/o events and the reactor has i/o readiness and needs to be polled 
            // and wake the futures 
            let events = if self.reactor.borrow().waiting_on_events() {
                println!("waiting on events");
                match self.reactor.borrow_mut().poll() {
                    Ok(events) => events,
                    Err(err) => {
                        if err.kind() == std::io::ErrorKind::Interrupted {
                            break;
                        } else { 
                            vec![]
                        }
                    },
                }
            } else { 
                println!("breaking from here");
                vec![]
            };
            self.wake_futures_on_io(events);
            
        }
    }

    pub fn wake_futures_on_io(&self, events: Vec<Event>) {
        let wakers = self.reactor.borrow_mut().get_wakers(events);
        let _ = wakers.into_iter().map(|waker| waker.wake()).collect::<Vec<_>>();
    }
}