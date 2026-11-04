use crate::{
    intrusive_list::IntrusiveList,
    libstd::{Arc, thread},
    mc,
};

#[test]
fn push_pop() {
    mc::run(|| {
        let list = IntrusiveList::new();

        list_entry!(w1);
        list_entry!(w2);
        list.push_back(w1, 0);
        list.push_back(w2, 1);

        let l = list.lock();
        assert!(l.list.head.is_some());
        assert_eq!(l.list.len(), 2);
        drop(l);

        assert_eq!(list.pop_front(), Some(0));
        assert_eq!(list.len(), 1);
        assert_eq!(list.pop_front(), Some(1));
        assert_eq!(list.len(), 0);
        assert_eq!(list.pop_front(), None);
        assert_eq!(list.len(), 0);
    });
}

#[test]
#[cfg(compile_fail)]
fn entry_cannot_outlive_list() {
    // This pattern should yield a "list does not live long enough" error,
    // since the `Node<'l>` borrows the `IntrusiveList` and accesses it on drop.
    // This is needed to ensure that all entries are removed from the list
    // before the list itself is dropped.

    list_entry!(entry);

    let list = IntrusiveList::new();
    list.push_back(entry, ()); //~ E0597
}

/// Tests the `Drop` behavior of `IntrusiveList` and its entries.
#[test]
fn drop_list_and_elems() {
    mc::run(|| {
        let list = IntrusiveList::new();

        {
            // "loose" waiter not in any list.
            list_entry!(waiter);

            if false {
                // (for type inference only)
                list.push_back(waiter, 456);
            }
        }

        {
            list_entry!(waiter);
            let wptr = waiter.node_ptr();
            list.push_back(waiter, 123);

            let l = list.mutex().lock();
            assert_eq!(l.list.head, Some(wptr));
            assert_eq!(l.list.tail, Some(wptr));
        }

        let l = list.mutex().lock();
        assert_eq!(l.list.head, None);
        assert_eq!(l.list.tail, None);
        drop(l);

        {
            list_entry!(w1);
            list_entry!(w2);
            let p1 = w1.node_ptr();
            let p2 = w2.node_ptr();
            list.push_back(w1, 1);
            list.push_back(w2, 2);

            let l = list.mutex().lock();
            assert_eq!(l.list.head, Some(p1));
            assert_eq!(l.list.tail, Some(p2));
        }

        let l = list.mutex().lock();
        assert_eq!(l.list.head, None);
        assert_eq!(l.list.tail, None);
        drop(l);

        list_entry!(w1);
        list_entry!(w2);
        list.push_back(w1, 1);
        list.push_back(w2, 2);
    });
}

#[test]
fn elem_destructor() {
    mc::run(|| {
        let list = IntrusiveList::new();

        list_entry!(w);
        list.push_back(w, String::from("hello world"));

        list_entry!(w);
        list.push_back(w, String::from("hello hell"));

        let mut lock = list.lock();
        lock.with_pop_front(|d| {
            assert_eq!(d, "hello world");
        })
        .unwrap();
    });
}

#[test]
#[should_panic = "waker panic"]
#[cfg_attr(loom, ignore = "loom aborts when the closure panics")]
fn panicking_waker() {
    // Check that a waker panic is handled right (by clearing the removed entry's
    // `list` field to restore safety).
    mc::run(|| {
        let list = IntrusiveList::new();

        list_entry!(w);
        list.push_back(w, 123);

        list.for_each(|_| panic!("waker panic"));
    });
}

#[test]
fn race_pop() {
    mc::run(|| {
        let list = Arc::new(IntrusiveList::new());

        list_entry!(w);
        list.push_back(w, 1);
        list_entry!(w);
        list.push_back(w, 2);

        // Race two invocations of `pop_front` against eachother.
        let h = {
            let list = list.clone();
            thread::spawn(move || {
                let j = list.pop_front().unwrap();
                j
            })
        };

        let i = list.pop_front().unwrap();
        let j = h.join().unwrap();

        assert!(i == 1 && j == 2 || i == 2 && j == 1);
    });
}

#[test]
fn race_drop_pop() {
    mc::run(|| {
        let list = Arc::new(IntrusiveList::new());

        // Race the list entry destructor against a `pop_front` invocation.
        let h = {
            list_entry!(w);
            list.push_back(w, 1);

            list_entry!(w);
            list.push_back(w, 2);

            // We want the `pop_front` to be able to race with the entry destructors, so we put
            // everything in a scope and only join the thread after.
            {
                let list = list.clone();
                thread::spawn(move || list.pop_front())
            }
        };

        h.join().unwrap();
    });
}

#[test]
fn race_push_back_and_entry_drop() {
    mc::run(|| {
        let list = Arc::new(IntrusiveList::new());

        // Two threads concurrently push and then drop an entry.
        let h = {
            let list = list.clone();
            thread::spawn(move || {
                list_entry!(w);
                list.push_back(w, 2);
            })
        };

        {
            list_entry!(w);
            list.push_back(w, 1);
        }

        h.join().unwrap();
    });
}
