//! The conformance scenarios whose outcome depends on tokio's real clock.
//!
//! The paused clock runs every scenario, but moves only while every task
//! waits, and in whole milliseconds. A scenario belongs here as well when a
//! timer that rings late or is rounded, time that passes during a turn or
//! between two readings, or another process can change what it checks. To add
//! one, name it below in the list of its macro arm, which is the one that
//! names it in `teatro_conformance`, with a comment that says what the real
//! clock adds. Prefer the shortest scenario for each kind of timing: these
//! sleep through every wait.

extern crate alloc;

#[path = "../harness/live.rs"]
mod harness;

mod conformance {
    use core::time::Duration;

    use teatro_conformance::crashes;
    use teatro_fixtures::part;
    use teatro_fixtures::rerun;
    use teatro_fixtures::tell;

    use crate::harness::Harness;

    teatro_conformance::conformance_tests!(@tests Harness;
        // The response timeout of a call that waits.
        replies_time_out,
        // A time to live that ends in a mailbox.
        expired_requests_are_never_handled,
        // The wait of a deferred save.
        deferred_turns_are_saved_after_waiting,
        // The same wait, while turns take time of their own.
        busy_grains_save_deferred_turns_in_time,
        // Idle retirement.
        retired_grains_reload_their_saved_state,
    );

    teatro_conformance::conformance_tests!(@timeouts Harness;
        // A reply and a timeout that are both due when the caller looks.
        replies_already_here_are_returned_after_the_timeout,
        // A wait for a reply that gets only what waiting for room left.
        calls_that_waited_for_room_here_end_after_one_timeout,
        // The deadline of an item, counted from its offer and not from its
        // link.
        items_for_unknown_types_are_given_up_after_one_timeout,
    );

    teatro_conformance::conformance_tests!(@cluster Harness;
        // Renewals that have to come before the lease ends.
        silos_renew_their_lease_while_advertisements_hang,
        // The same during a drain, over several renewals.
        draining_silos_renew_their_lease_while_the_word_of_it_hangs,
        // A renewal and the end of its lease at nearly the same time.
        silos_renewing_as_their_lease_ends_serve_again,
        // The end of the lease before that of the renewal.
        silos_whose_renewals_hang_fence_in_time,
        // The end of the lease before that of the advertisements.
        draining_silos_whose_directory_hangs_fence_in_time,
        // A lease that ends while the directory is away.
        silos_that_lose_their_lease_fence_their_grains,
        // A fence whose deadline has passed as it starts.
        silos_whose_lease_lapsed_fence_at_once,
        // Advertisements that are due again before the next renewal.
        silos_whose_lease_lapsed_are_found_again_at_once,
        // Turns on both sides of the deadline of a fence.
        fenced_activations_stop_serving_at_the_deadline,
        // Senders that wait until the claims of another silo lapse.
        senders_wait_out_the_fence_of_the_silo_holding_their_grain,
        // A location trusted for a time, while a call waits longer.
        calls_leave_a_hung_holder_once_its_location_lapsed,
        // A claim asked for again before the first one is answered.
        answers_to_an_earlier_claim_settle_nothing,
        // Two silos that count the same timeout.
        calls_to_a_full_grain_elsewhere_are_refused_at_the_response_timeout,
        // A drain that waits out one timeout after the other.
        drains_return_while_the_word_of_them_hangs,
        // A timeout that ends a drain without a window.
        drains_give_up_replies_their_link_never_answers_for,
        // A window that passes while a link holds a message.
        drains_past_their_window_give_up_what_they_still_hand_on,
        // A schedule counted from its new start.
        a_reminder_started_again_replaces_the_schedule,
        // Periods counted on across two silos.
        periodic_reminders_keep_their_schedule_across_a_drain,
        // Periods that pass during a fence.
        periodic_reminders_keep_firing_across_a_fence,
        // Waits until an instant that has passed, for many grains.
        reminders_of_many_grains_all_move_at_a_drain,
        // The same, and slowed down by the directory.
        reminders_of_many_grains_move_through_a_narrow_directory,
        // A window that has passed as its drain starts.
        reminders_of_a_drain_cut_short_still_fire_once,
    );

    teatro_conformance::conformance_tests!(@executor Harness;
        // A task that starts only once its frame expired.
        frames_overdue_in_the_spawner_reach_no_grain,
        // An item offered again as its first offer expires before its turn.
        items_offered_again_before_a_late_turn_are_heard_once,
    );

    teatro_conformance::conformance_tests!(@full Harness;
        // What is left of a wait, read again on its way.
        calls_handed_over_tell_how_long_their_caller_waits,
        // The same, after a wait for a link.
        calls_that_waited_for_a_link_say_what_is_left_of_their_wait,
        // The same for a time to live.
        calls_that_waited_for_a_link_say_what_is_left_of_their_time_to_live,
    );

    teatro_conformance::conformance_tests!(@queues Harness;
        // Two waits that share a timeout: the only scenario seen to notice
        // when every sleep ends less than a millisecond early.
        sends_wait_one_response_timeout_in_all,
        // The same, with the first wait in the ingress.
        messages_let_through_by_an_ingress_wait_one_response_timeout_in_all,
        // An end that is kept from one attempt to the next.
        offered_sends_that_come_back_keep_their_end,
        // A wait for room that ends no sooner than it should.
        calls_to_a_grain_elsewhere_that_stays_full_are_refused_at_the_end,
        // A refusal that has to come before the timeout of the caller.
        calls_sent_on_to_a_full_grain_wait_on_the_silo_that_sent_them,
        // Room for calls that comes just as they end, over and over.
        calls_refused_as_room_appears_never_run,
        // The same for one-way messages.
        sends_given_up_as_room_appears_never_arrive,
        // An offer whose task starts too late.
        offers_overdue_in_the_spawner_give_their_turn_back,
        // A receipt that comes after the end of its leave.
        sends_whose_receipt_is_late_are_reported_once,
    );

    teatro_conformance::conformance_tests!(@delivery Harness;
        // A sender slower than the idle time of its grain.
        messages_outlast_activations_that_idle_out,
        // The same until the deadline of the message.
        messages_missing_idle_activations_end_at_the_deadline,
    );

    teatro_conformance::conformance_tests!(@firings Harness;
        // The wait for an acknowledgement.
        firings_nobody_hears_of_are_repeated_after_the_ack_wait,
        // The same wait beside the shorter one of a retry.
        firings_that_may_still_run_are_not_repeated_before_the_ack_wait,
        // A time to live that another silo goes on counting.
        firings_that_expire_on_another_silo_are_not_handled,
    );

    teatro_conformance::conformance_tests!(@replay Harness;
        // An entry that expires while others wait for a drain.
        attempts_for_a_grain_that_a_drain_moves_run_there,
        // A limit and a timeout counted one after the other.
        attempts_that_waited_too_long_run_nothing,
        // An entry that expires before its task starts.
        entries_expire_while_their_task_waits,
    );

    teatro_conformance::conformance_tests!(@channel Harness;
        // A stored message that expires on the wall clock.
        a_message_that_expires_as_its_attempt_waits_does_not_run,
        // The same behind a turn that takes its time.
        a_message_that_expires_behind_another_does_not_run,
    );

    teatro_conformance::conformance_tests!(@drains Harness;
        // The window of a drain.
        drains_end_at_their_window_while_an_activator_waits,
        // Outcomes given up just before a drain and during it.
        drains_are_cut_short_by_outcomes_given_up_on_their_way,
        // A frame that never settles, waited for no less than a window or a
        // timeout.
        drains_are_cut_short_by_frames_no_link_settles,
    );

    teatro_conformance::conformance_tests!(@losses Harness;
        // A second drain that waits for longer than the first.
        drains_outwait_the_lookups_an_earlier_one_leaves,
    );

    teatro_conformance::conformance_tests!(@leaving Harness;
        // Attempts repeated until a deadline.
        messages_sent_on_are_tried_until_their_deadline,
        // The alarm of the ingress, set anew for each attempt.
        drains_wait_for_what_no_silo_hosts_yet,
        // The same alarm, for the deadline of a message.
        one_way_messages_after_a_drain_are_reported_at_their_deadline,
    );

    teatro_conformance::reminder_tests!(Harness;
        // A reminder that comes once, and not early.
        reminders_without_period_fire_once,
        // A period, counted from one firing to the next.
        periodic_reminders_keep_firing,
        // A firing that has to arrive within a fixed sleep, beside a new
        // deadline.
        reminders_started_again_while_a_firing_is_on_its_way_keep_their_schedule,
        // One timer for the deadlines of many grains.
        one_clock_wakes_many_reminder_grains_at_their_deadlines,
        // The pace at which the clock tells grains again.
        grains_a_full_clock_did_not_hear_of_are_told_again,
        // A deadline read on a clock with another origin.
        tables_read_on_another_clock_keep_their_deadlines,
        // Waits that grow, and take no less than they should.
        one_shots_whose_turn_keeps_failing_wait_longer_each_time,
        // A firing that expires as its grain is busy.
        one_shots_that_expire_as_their_grain_is_busy_are_given_up_once,
        // The same for one period out of many.
        periodic_reminders_skip_a_period_that_expires_as_their_grain_is_busy,
        // A reminder worth nothing once it is due.
        reminders_expire_by_the_time_to_live_of_their_message,
        // Idle retirement before a deadline.
        armed_grains_idle_out_and_still_fire,
        // Idle retirement between two periods.
        reminder_grains_save_their_table_as_they_idle_out,
        // The time since the epoch, when there is none.
        reminders_kept_longer_than_the_silo_need_the_time_since_the_epoch,
        // Deadlines that a second silo reads from the time since the epoch.
        reminders_of_a_crashed_silo_fire_untouched,
        // Periods missed while no silo ran.
        periodic_reminders_of_a_crashed_silo_catch_up_once,
        // The interval between two looks through a store.
        later_looks_find_what_is_due_by_then,
        // The wait before a page is asked for again.
        pages_the_store_fails_are_asked_for_again,
        // How long a look waits for a grain that does not answer.
        grains_that_do_not_answer_hold_up_no_look,
        // Two silos that look at their own pace.
        silos_looking_through_one_store_fire_a_reminder_once,
    );

    /// How long the process may take that a panic is to end, on a busy machine.
    const WITHIN: Duration = Duration::from_secs(60);

    /// A panic in a write turn ends the process: that turn is neither saved nor
    /// answered, and the one before it stays both.
    #[test]
    fn a_panicking_write_turn_ends_the_process() {
        if part().is_some() {
            return <Harness as teatro_conformance::Harness>::run(|binding| {
                crashes::a_panicking_write_turn::<Harness>(binding, tell)
            });
        }
        let path = concat!(module_path!(), "::a_panicking_write_turn_ends_the_process");
        let ended = rerun(path, "panic", WITHIN);
        assert!(
            ended.aborted() && ended.stderr.contains(crashes::BLOWN),
            "{ended:?}"
        );
        assert_eq!(ended.told(), crashes::TOLD);
    }
}
