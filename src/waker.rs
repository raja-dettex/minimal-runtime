use std::{rc::Rc, sync::mpsc::Sender, task::{RawWaker, RawWakerVTable, Waker}};

use crate::task_queue::Task;

pub struct TaskWaker { 
    task: Rc<Task>,
    sender: Sender<Rc<Task>>
}

impl TaskWaker {
    const VTABLE: RawWakerVTable = RawWakerVTable::new(Self::clone, Self::wake, Self::wake_by_ref, Self::drop);
    pub fn new(task: Rc<Task>, sender: Sender<Rc<Task>>) -> Waker {
        let waker = TaskWaker { task, sender};
        let ptr = Rc::into_raw(Rc::new(waker));
        let vtable = &Self::VTABLE;
        unsafe { Waker::from_raw(RawWaker::new(ptr as *const _, vtable))}
    } 
    unsafe fn clone(ptr: *const ()) -> RawWaker {
        let waker = std::mem::ManuallyDrop::new(Rc::from_raw(ptr as *const TaskWaker));
        let cloned_waker = Rc::clone(&waker);
        let raw_ptr = Rc::into_raw(cloned_waker);
        RawWaker::new(raw_ptr as *const (), &Self::VTABLE)
    }

    unsafe fn wake(ptr: *const ()) {
        println!("waking");
        let waker = Rc::from_raw(ptr as *const TaskWaker);
        waker.sender.send(Rc::clone(&waker.task));
    }

    unsafe fn wake_by_ref(ptr : *const ()) {
        let waker = Rc::from_raw(ptr as *const TaskWaker);
        waker.sender.send(Rc::clone(&waker.task));
    }

    unsafe fn drop(ptr: *const ()) {
        drop(Rc::from_raw(ptr as *const TaskWaker));
    }
}