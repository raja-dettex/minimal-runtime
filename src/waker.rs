use std::{collections::VecDeque, rc::Rc, sync::{Arc, Mutex}, task::{RawWaker, RawWakerVTable, Waker}};

use crate::{slab::TaskId};

pub struct TaskWaker { 
    task_id: TaskId,
    sender: Arc<Mutex<VecDeque<TaskId>>>
}

impl TaskWaker {
    const VTABLE: RawWakerVTable = RawWakerVTable::new(Self::clone, Self::wake, Self::wake_by_ref, Self::drop);
    pub fn new(task_id: TaskId, sender: Arc<Mutex<VecDeque<TaskId>>>) -> Waker {
        let waker = TaskWaker { task_id, sender};
        let ptr = Rc::into_raw(Rc::new(waker));
        let vtable = &Self::VTABLE;
        unsafe { Waker::from_raw(RawWaker::new(ptr as *const _, vtable))}
    } 
    // unsafe fn clone(ptr: *const ()) -> RawWaker {
    //     let waker = std::mem::ManuallyDrop::new(Rc::from_raw(ptr as *const TaskWaker));
    //     let cloned_waker = Rc::clone(&waker);
    //     let raw_ptr = Rc::into_raw(cloned_waker);
    //     RawWaker::new(raw_ptr as *const (), &Self::VTABLE)
    // }

    unsafe fn clone(ptr: *const ()) -> RawWaker { 
        let waker = unsafe {  &*(ptr as *const TaskWaker) };
        let cloned = TaskWaker { 
            task_id: waker.task_id,
            sender: Arc::clone(&waker.sender)
        };
        let raw = Box::into_raw(Box::new(cloned));
        RawWaker::new(raw as *const (), &Self::VTABLE)
    }

    unsafe fn wake(ptr: *const ()) {
        let waker = unsafe { Box::from_raw(ptr as *mut TaskWaker) };
        waker.sender.lock().unwrap().push_back(waker.task_id);
    }

    unsafe fn wake_by_ref(ptr : *const ()) {
        let waker = unsafe {  &*(ptr as *const TaskWaker) };
        waker.sender.lock().unwrap().push_back(waker.task_id);
    }

    unsafe fn drop(_ptr: *const ()) {
        //drop(Box::from_raw(ptr as *mut TaskWaker));
    }
}