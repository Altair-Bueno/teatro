//! What the macro does not read.

teatro_silo::silo! {
    struct UnknownKind on TokioLocal {
        hellos: persisted HelloApi => Hello in MemoryStores,
    }
}

teatro_silo::silo! {
    struct NoKind on TokioLocal {
        hellos: Host<HelloApi, Self>,
    }
}

teatro_silo::silo! {
    struct NoStore on TokioLocal {
        hellos: stored HelloApi => Hello,
    }
}

teatro_silo::silo! {
    struct StoreOfNone on TokioLocal {
        hellos: pinned HelloApi => Hello in MemoryStores,
    }
}

teatro_silo::silo! {
    struct TwoStores on TokioLocal {
        hellos: stored HelloApi => Hello in MemoryStores by Mine,
    }
}

teatro_silo::silo! {
    struct PartOfRemote on TokioLocal {
        hellos: remote HelloApi by Keyed<Hello>,
    }
}

teatro_silo::silo! {
    struct NoPart on TokioLocal {
        hellos: hosted HelloApi => Hello,
    }
}

teatro_silo::silo! {
    struct WholePinned on TokioLocal {
        hellos: pinned HelloApi as Hello,
    }
}

teatro_silo::silo! {
    struct WholePool on TokioLocal {
        hellos: pool HelloApi as Hello,
    }
}

teatro_silo::silo! {
    struct NoGrain on TokioLocal {
        hellos: pinned HelloApi,
    }
}

teatro_silo::silo! {
    struct NoBinding {
        hellos: pinned HelloApi => Hello,
    }
}

teatro_silo::silo! {
    struct Borrows<'a> on TokioLocal {
        hellos: pinned HelloApi => Hello<'a>,
    }
}

teatro_silo::silo! {
    struct NoThreads on TokioLocal {
        hellos: pinned HelloApi => Hello on TokioLocal,
    }
}

teatro_silo::silo! {
    struct NoBackend on TokioLocal in {
        hellos: pinned HelloApi => Hello,
    }
}

teatro_silo::silo! {
    struct TwoClusters on TokioLocal in Lan {
        hellos: pinned HelloApi => Hello,
        cluster: pinned NodesApi => Nodes,
    }
}

teatro_silo::silo! {
    struct BlockingOnLocal on TokioLocal {
        work: blocking on local,
    }
}

teatro_silo::silo! {
    struct PartOfBlocking on TokioLocal {
        work: blocking by Mine,
    }
}

teatro_silo::silo! {
    struct NoTraces on TokioLocal {
        traces: traces,
    }
}

teatro_silo::silo! {
    struct PartOfTraces on TokioLocal {
        traces: traces by Mine,
    }
}

teatro_silo::silo! {
    struct TwoTraces on TokioLocal {
        ours: traces in Mine,
        theirs: traces in Mine,
    }
}

teatro_silo::silo! {
    struct OverOfPinned on TokioLocal {
        hellos: pinned HelloApi => Hello over by_name,
    }
}

teatro_silo::silo! {
    struct NoGrainLink on TokioLocal {
        hellos: virtual HelloApi => Hello over by_name through outbox,
    }
}

fn main() {}
