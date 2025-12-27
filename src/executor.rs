use std::{cell::RefCell, collections::VecDeque, rc::Rc, sync::{Arc, Mutex}, task::Context};

use crate::{reactor::{Event, Reactor}, slab::{Task, TaskId, TaskSlab}, waker::TaskWaker};

pub struct Executor {
    pub task_slab: TaskSlab,
    pub run_queue: Arc<Mutex<VecDeque<TaskId>>>,
    pub reactor: Rc<RefCell<Reactor>>,
}


impl Executor  {
    pub fn new(cap: usize) -> Self {
        let reactor = Reactor::new().unwrap();
        Self { 
            task_slab: TaskSlab::new(cap),
            run_queue: Arc::new(Mutex::new(VecDeque::new())),
            reactor: Rc::new(RefCell::new(reactor)),
        }
    }

    pub fn new_with_reactor(reactor: Rc<RefCell<Reactor>>,cap: usize) -> Self {
        Self { 
            task_slab: TaskSlab::new(cap),
            run_queue: Arc::new(Mutex::new(VecDeque::new())),
            reactor,
        }
    }

    pub fn spawn<F>(&mut self, fut: F) -> std::io::Result<()>
    where F: Future<Output = ()> + 'static
    {
        let task = Task {
            future: RefCell::new(Box::pin(fut))
        };
        let task_id = self.task_slab.insert(task)?;
        self.run_queue.lock().unwrap().push_back(task_id);
        //*self.clock.lock().unwrap() += 1;
        //let _ = self.task_queue.borrow_mut().sender.send(Rc::new(task));
        // and wait for the reactor to notify
        let _ = self.reactor.borrow_mut().notify().unwrap();
        Ok(())
    }


    pub fn run(&mut self) {
        loop {
            loop {
                // pop the id from the task queue
                let (task_id, task) = if let Some(task_id) = self.run_queue.lock().unwrap().pop_front() { 
                    if self.task_slab.contains(task_id) && let Some(task) = self.task_slab.get(task_id) { 
                        (task_id, task)
                    } else { 
                        continue;
                    }
                } else { 
                    break;
                };
                // compose a waker 
                let waker = TaskWaker::new(task_id, self.run_queue.clone());
                let mut context = Context::from_waker(&waker);
                match task.future.borrow_mut().as_mut().poll(&mut context) {
                     std::task::Poll::Ready(_output) => {
                        println!(
                            "The future has completed and returned on thread {:?}",
                            std::thread::current().id()
                        );
                    }
                    std::task::Poll::Pending => {
                        println!(
                            "The future task is pending on thread {:?}",
                            std::thread::current().id()
                        );
                    }
                }
            }
            // check wheather the tasks are waiting on i/o events 
            // or there is anything in the task queue
            if !self.reactor.borrow().waiting_on_events() && self.run_queue.lock().unwrap().is_empty() {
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