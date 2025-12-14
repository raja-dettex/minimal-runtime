use std::{collections::{BTreeMap, HashMap}, io::{Read, Write}, os::{fd::{AsRawFd, RawFd}, unix::net::UnixStream}, task::{Context, Waker}, time::Instant};

use libc::{epoll_ctl, epoll_event, epoll_wait};

#[derive(Debug)]
pub struct Event {
    pub fd: usize,
    pub readable: bool,
    pub writable: bool,
}

impl Event {
    pub fn none(fd: usize) -> Event {
        Event {
            fd,
            readable: false,
            writable: false,
        }
    }

    pub fn readable(fd: usize) -> Event {
        Event {
            fd,
            readable: true,
            writable: false,
        }
    }

    pub fn writable(fd: usize) -> Event {
        Event {
            fd,
            readable: false,
            writable: true,
        }
    }

    pub fn all(fd: usize) -> Event {
        Event {
            fd,
            readable: true,
            writable: true,
        }
    }
}

#[derive(Debug)]
pub enum InterestType {
    Read,
    Write,
}

#[derive(Debug)]
pub struct Reactor { 
    epoll_fd: RawFd,
    notifier: (UnixStream, UnixStream),
    readable: HashMap<usize, Vec<Waker>>,
    writable: HashMap<usize, Vec<Waker>>,
    timers: BTreeMap<Instant, Vec<Waker>>
}

impl Reactor { 
    pub fn new() -> std::io::Result<Self> {
        let epoll_fd = unsafe { libc::epoll_create1(0)};
        if epoll_fd == -1 { 
            return Err(std::io::Error::from_raw_os_error(0));
        }
        let (reader, writer) = UnixStream::pair()?;
        println!("before reader non blocking");
        reader.set_nonblocking(true)?;
        println!("before writer non blocking");
        writer.set_nonblocking(true)?;
        let mut reactor = Self {
            epoll_fd: epoll_fd as RawFd,
            notifier: (reader, writer),
            readable: HashMap::new(),
            writable: HashMap::new(),
            timers: BTreeMap::new()
        };
        println!("before watching over epoll_fd");
        reactor.modify(reactor.notifier.0.as_raw_fd(), Event::readable(reactor.notifier.0.as_raw_fd() as usize))?;
        println!("after epoll modify");
        Ok(reactor)
    }


    pub fn get_interest(&self, source: usize) -> Event { 
        match(
            self.readable.contains_key(&source),
            self.writable.contains_key(&source)
        ) {
             (false, false) => Event::none(source),
            (true, false) => Event::readable(source),
            (false, true) => Event::writable(source),
            (true, true) => Event::all(source),
        }
    }
    pub fn wake_expired_timers(&mut self) { 
        let now = Instant::now();
        let due_keys: Vec<Instant> = self.timers.range(..=now).map(|(k, _)| *k).collect();
        println!("due keys are :{due_keys:?}");
        for key in due_keys { 
            if let Some(wakers) = self.timers.remove(&key) { 
                for waker in wakers { 
                    println!("waking wakers");
                    waker.wake();
                }
            }
        }
    }
    pub fn register_timer(&mut self, wake_at: Instant, context: &mut Context) {
        println!("registering timers");
        self.timers.entry(wake_at).or_default().push(context.waker().clone());
    }



    pub fn register_interest(
        &mut self,
        source: i32, 
        interest: InterestType,
        context: &mut Context
    ) {
        match interest {
            InterestType::Read => {
                self.readable.entry(source as usize)
                .and_modify(|v| v.push(context.waker().clone()))
                .or_insert(vec![context.waker().clone()]);
                self.modify(source , Event::readable(source as usize)).unwrap();
            },
            InterestType::Write => {
                self.writable.entry(source as usize)
                .and_modify(|v| v.push(context.waker().clone()))
                .or_insert(vec![context.waker().clone()]);
                self.modify(source, Event::writable(source as usize)).unwrap();
            },
        }
    }

    pub fn get_wakers(&mut self, events: Vec<Event>) -> Vec<Waker> {
        let mut wakers = Vec::new();
        for event in events { 
            if event.readable {
                if let Some(waker) = self.readable.remove(&event.fd) {
                    wakers.extend(waker);
                }
            }
            else if event.writable {
                if let Some(waker) = self.writable.remove(&event.fd) {
                    wakers.extend(waker);
                }
            }
        }
        return wakers;
    }
    pub fn waiting_on_events(&self) -> bool { 
        if self.readable.is_empty() && self.writable.is_empty() && self.timers.is_empty(){
            return false;
        }
        true
    }

    pub fn add(&mut self, source: RawFd) -> std::io::Result<()> {
        self.modify(source , self.get_interest(source as usize))?;
        Ok(())
    }

    pub fn notify(&mut self) -> std::io::Result<usize>{ 
        self.notifier.0.write(&[1u8])
    }
    pub fn remove(&mut self, fd: RawFd, event: Event) -> std::io::Result<()> {
        self.readable.remove(&(fd as usize));
        self.writable.remove(&(fd as usize));
        let mut epoll_ev: libc::epoll_event = unsafe { std::mem::zeroed() };
        epoll_ev.events = 0;

        if event.readable {
            epoll_ev.events |= libc::EPOLLIN as u32;
        }
        if event.writable {
            epoll_ev.events |= libc::EPOLLOUT as u32;
        }

        // Keep consistent with modify()’s data layout
        epoll_ev.u64 = event.fd as u64;

        let res = unsafe { libc::epoll_ctl(self.epoll_fd, libc::EPOLL_CTL_DEL, fd, &mut epoll_ev) };
        if res < 0 {
            let err = std::io::Error::last_os_error();
            // Ignore harmless cases
            if err.raw_os_error() == Some(libc::EBADF)
                || err.raw_os_error() == Some(libc::ENOENT)
                || err.raw_os_error() == Some(libc::EINVAL)
            {
                return Ok(());
            }
            return Err(err);
        }

        Ok(())
    }
 
    pub fn modify(&self, fd: RawFd, ev: Event) -> std::io::Result<()> {
        if !ev.readable && !ev.writable {
            return Ok(());
        }

        let mut epoll_ev: libc::epoll_event = unsafe { std::mem::zeroed() };
        epoll_ev.events = 0;

        if ev.readable {
            epoll_ev.events |= libc::EPOLLIN as u32;
        }
        if ev.writable {
            epoll_ev.events |= libc::EPOLLOUT as u32;
        }

        // store fd or any user data
        epoll_ev.u64 = ev.fd as u64;

        let res = unsafe { libc::epoll_ctl(self.epoll_fd, libc::EPOLL_CTL_ADD, fd, &mut epoll_ev) };
        if res < 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(())
    }


    pub fn poll(&mut self) -> std::io::Result<Vec<Event>>{
        let timeout_ms = if let Some((&when, _)) = self.timers.iter().next() { 
            let now = Instant::now();
            if when <= now { 
                0
            } else {
                let dur = when - now;
                if dur.as_millis() > i32::MAX as u128 {
                    i32::MAX
                } else {
                    dur.as_millis() as i32
                }
            }
        } else { 
            -1
        };
        println!("poll timeout millis: {timeout_ms}");
        let mut events: Vec<libc::epoll_event> = vec![unsafe { std::mem::zeroed()}; 64];
        let result = unsafe { epoll_wait(
            self.epoll_fd, 
            events.as_mut_ptr(), 
            events.len() as i32, 
            timeout_ms) };
        if result < 0 {

        }
        let mut mapped_events = Vec::new();
        for i in 0..result { 
            let event = events[i as usize];
            let fd = event.u64 as RawFd;
            if fd == self.notifier.0.as_raw_fd() {
               
                let mut buf = [0u8; 8];
                let _ = self.notifier.0.read(&mut buf);
                self.modify(self.notifier.0.as_raw_fd(), 
                    Event::readable(self.notifier.0.as_raw_fd() as usize))?;
                continue;
            }
            println!("actual fd");
             // Translate epoll flags into Event
            let readable = (event.events & libc::EPOLLIN as u32) != 0;
            let writable = (event.events & libc::EPOLLOUT as u32) != 0;

            mapped_events.push(Event { fd: fd as usize, readable, writable });
        }
        println!("waking expired timers");
        self.wake_expired_timers();
        Ok(mapped_events)
    }
}