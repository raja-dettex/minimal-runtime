use std::{cell::RefCell, pin::Pin, rc::Rc, sync::mpsc::{self, Receiver, Sender}};

pub struct Task {
    pub id: usize, 
    pub future: RefCell<Pin<Box<dyn Future<Output = ()> + 'static>>>
}

pub struct TaskQueue { 
    pub tasks: Vec<Rc<Task>>,
    pub sender: Sender<Rc<Task>>,
    receiver: Receiver<Rc<Task>>
}

impl TaskQueue { 
    pub fn new() -> Self {
        let (sender, receiver) = mpsc::channel();
        Self { 
            tasks: Vec::new(),
            sender,
            receiver
        }
    }

    pub fn recv(&mut self) { 
        if let Ok(task) = self.receiver.try_recv() {
            self.tasks.push(task);
        }
    }


    pub fn pop(&mut self) -> Option<Rc<Task>>{
        self.tasks.pop()
    }

    pub fn len(&self) -> usize {
        self.tasks.len()
    }

    pub fn is_empty(&self) -> bool { 
        self.tasks.is_empty()
    }
}