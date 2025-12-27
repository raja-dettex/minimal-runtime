use std::io::ErrorKind;

use std::{cell::RefCell, pin::Pin};

//#[derive(Debug)]
pub struct Task {
    pub future: RefCell<Pin<Box<dyn Future<Output = ()> + 'static>>>
}

#[derive(Clone,Copy, Debug)]
pub struct TaskId { 
    index: usize,
    generation: u32
}

pub struct TaskSlot { 
    task: Option<Task>,
    generation: u32
}

pub struct TaskSlab { 
    slots: Vec<TaskSlot>,
    freed: Vec<TaskId>,
    cap: usize
}

impl TaskSlab { 
    pub fn new(cap: usize) -> Self { 
        Self { slots: Vec::new(), freed: Vec::new(),cap}
    }

    pub fn insert(&mut self, task: Task) -> std::io::Result<TaskId>{
        if let Some(task_id) = self.freed.pop() { 
            let slot = &mut self.slots[task_id.index];
            debug_assert!(slot.task.is_none());
            slot.task = Some(task);
            return Ok(TaskId { index: task_id.index, generation: slot.generation})
        }
        if self.slots.len() >= self.cap {
            return Err(std::io::Error::new(ErrorKind::OutOfMemory, "slots cap exhausted"))
        }
        let slot = TaskSlot { task :Some(task), generation: 0};
        let index = self.slots.len();
        self.slots.push(slot);
        Ok(TaskId { 
            index,
            generation: 0
        })
    }


    pub fn get(&mut self, task_id: TaskId) -> Option<&mut Task> {
        let slot = self.slots.get_mut(task_id.index)?;
        if slot.generation != task_id.generation { 
            return None;
        }
        slot.task.as_mut()
    }

    pub fn remove(&mut self, task_id: TaskId) -> Option<Task> { 
        let slot = self.slots.get_mut(task_id.index)?;
        if slot.generation != task_id.generation { 
            return None;
        }
        let task = slot.task.take()?;
        let _ = slot.generation.wrapping_add(1);
        self.freed.push(task_id);
        Some(task)
    }

    pub fn contains(&self, task_id: TaskId) -> bool {
        self.slots.get(task_id.index).
        map(|slot| slot.generation == task_id.generation).unwrap_or(false)
    }

    pub fn len(&self) -> usize { 
        self.slots.len() - self.freed.len()
    }

    pub fn is_empty(&self) -> bool { 
        self.len() == 0
    }
}