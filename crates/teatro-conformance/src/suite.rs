//! The macro that runs the suite on a binding.

#[cfg(doc)]
use crate::Harness;

/// Expands one `#[test]` per conformance scenario for a [`Harness`].
///
/// `($harness:ty)` expands every group. A test binary too big to compile with
/// all of them names one instead, `($harness:ty, on_silo)`, `cluster`, `room`,
/// `queues` or `recovery`, and other binaries take the rest. A new list goes
/// inside one of these groups: a new group would have to be named by every
/// such binary. No group runs on a real clock: the `live` tests of
/// teatro-tokio list the scenarios that need one, and say which do.
#[macro_export]
macro_rules! conformance_tests {
    ($harness:ty) => {
        $crate::conformance_tests!($harness, on_silo);
        $crate::conformance_tests!($harness, cluster);
        $crate::conformance_tests!($harness, room);
        $crate::conformance_tests!($harness, queues);
        $crate::conformance_tests!($harness, recovery);
    };
    ($harness:ty, on_silo) => {
        $crate::conformance_tests!(@tests $harness;
            virtual_grains_start_from_default_and_keep_writes,
            retired_grains_reload_their_saved_state,
            failed_write_turns_are_saved_without_a_reply,
            skipped_saves_store_nothing,
            skipped_saves_keep_the_entity_tag,
            skipped_saves_of_new_grains_stay_new,
            deferred_turns_are_saved_after_enough_turns,
            deferred_turns_are_saved_after_waiting,
            busy_grains_save_deferred_turns_in_time,
            saved_turns_store_deferred_ones,
            retiring_activations_save_deferred_turns,
            failed_saves_lose_deferred_turns,
            unbounded_hosts_save_deferred_turns_at_once,
            cleared_grains_leave_no_stored_value,
            clearing_cleared_grains_again_replies,
            saves_after_a_clear_store_the_grain_again,
            clears_supersede_deferred_turns,
            deferred_turns_after_a_clear_store_the_grain_again,
            failed_clears_are_reported_like_failed_saves,
            draining_saves_deferred_turns,
            draining_handles_queued_requests,
            draining_outlasts_the_response_timeout,
            drained_grains_refuse_requests,
            draining_twice_returns,
            draining_after_an_abandoned_drain_waits,
            unreadable_grains_are_never_activated,
            conflicting_saves_discard_the_turn,
            reads_interleave,
            reads_join_a_batch_until_a_write,
            overlapping_reads_know_their_grain,
            pools_take_one_request_per_member,
            pool_members_outlast_failed_turns,
            pools_start_members_again_after_failed_starts,
            lone_silos_hear_of_messages_no_pool_member_started_for,
            expired_requests_are_never_handled,
            calls_to_a_full_grain_here_are_handed_back_and_never_handled,
            calls_to_a_capability_the_silo_lacks_are_refused,
            replies_time_out,
            one_way_messages_arrive,
            references_reach_their_grain,
            references_report_calls_handed_back,
            outcomes_arrive_as_messages,
            lone_silos_hear_of_items_they_give_up,
            lone_silos_hear_of_messages_that_expired,
            lone_silos_hear_of_writes_to_stateless_grains,
            lone_silos_hear_of_outcomes_a_full_grain_did_not_take,
            subscribers_hear_what_is_published,
            items_published_at_once_keep_to_their_stream,
            subscribing_twice_delivers_once,
            stateless_workers_only_read,
            colocated_capabilities_share_the_key,
            grains_are_only_activated_where_placement_allows,
            unhosted_interfaces_hand_messages_back,
            retiring_activations_lose_no_requests,
            full_mailboxes_make_senders_wait,
            mailboxes_that_stay_full_hand_messages_back,
            full_activators_make_senders_wait,
            full_spawners_refuse_tasks,
            many_activations_start_at_once,
            abandoned_activations_end_under_load,
        );
    };
    ($harness:ty, cluster) => {
        $crate::conformance_tests!(@cluster $harness;
            calls_reach_grains_on_other_silos,
            one_way_messages_reach_other_silos,
            failed_turns_on_other_silos_answer_no_reply,
            grains_have_one_activation_across_silos,
            retired_grains_move_to_their_next_caller,
            drained_silos_hand_their_grains_over,
            memory_stored_grains_start_fresh_after_their_silo_drained,
            per_silo_stored_grains_may_start_fresh_after_idling_out,
            calls_from_other_silos_during_a_drain_get_their_reply,
            pinned_grains_reach_moved_grains_while_their_silo_drains,
            calls_that_claimed_as_a_drain_began_are_answered_elsewhere,
            last_turns_of_a_draining_silo_reach_their_grains_elsewhere,
            requests_to_a_retiring_grain_wait_for_its_next_activation,
            draining_the_last_host_fails_only_at_the_deadline,
            one_way_messages_from_a_draining_silo_reach_grains_remembered_on_it,
            callers_on_other_silos_of_the_last_host_fail_only_at_the_deadline,
            new_callers_of_a_draining_last_host_fail_only_at_the_deadline,
            senders_waiting_out_a_drain_fail_only_at_the_deadline,
            messages_waiting_out_a_drain_reach_the_next_host_once,
            calls_a_draining_silo_declined_wait_until_their_deadline,
            calls_a_draining_silo_declined_wait_on_silos_hosting_nothing,
            calls_a_fenced_silo_declined_wait_for_a_drain_on_silos_hosting_nothing,
            calls_a_fenced_silo_declined_fail_once_it_left,
            calls_a_fenced_silo_declined_fail_on_silos_hosting_nothing,
            calls_a_fenced_silo_declined_fail_without_a_directory,
            hosts_not_advertised_yet_take_the_grains_they_may_host,
            new_callers_of_a_drained_last_host_fail_at_once,
            senders_to_grains_nothing_ever_hosted_fail_at_once,
            senders_to_grains_whose_key_fits_no_frame_fail_at_once,
            frames_from_peers_to_grains_nothing_hosts_are_declined_at_once,
            senders_fail_at_once_while_the_directory_does_not_answer,
            senders_to_a_crashed_last_host_fail_once_the_directory_forgets_it,
            senders_to_a_last_host_that_crashed_while_draining_fail_once_it_is_forgotten,
            callers_wait_out_an_unreachable_holder_the_directory_still_names,
            drains_return_once_their_waiting_senders_are_answered,
            last_turns_sending_to_their_own_grain_reach_its_next_activation,
            replies_of_the_last_turns_leave_before_the_drain_returns,
            replies_of_the_last_reads_leave_before_the_drain_returns,
            replies_of_the_last_turns_leave_before_a_second_drain_returns,
            failures_of_the_last_turns_leave_before_the_drain_returns,
            outcomes_of_the_last_turns_leave_before_the_drain_returns,
            drains_give_up_replies_their_link_never_answers_for,
            drains_past_their_window_leave_unanswered_replies,
            drains_report_replies_their_link_refused,
            drains_report_outcomes_their_link_refused,
            drains_do_not_report_replies_lost_before_them,
            requests_queued_as_a_drain_ends_are_handed_on_before_it_returns,
            calls_waiting_for_the_ingress_as_a_drain_ends_are_not_lost_unseen,
            calls_to_a_full_ingress_are_refused_at_once,
            messages_to_send_again_as_a_drain_ends_leave_before_it_returns,
            calls_to_send_again_as_a_drain_ends_leave_before_it_returns,
            one_way_frames_beyond_a_full_ingress_leave_before_a_drain_returns,
            losses_reported_to_a_full_ingress_are_heard_before_a_drain_returns,
            outcomes_meeting_a_full_ingress_are_not_lost,
            silos_hear_of_outcomes_a_full_grain_did_not_take,
            silos_hear_of_outcomes_they_cannot_encode,
            replies_on_their_way_as_a_drain_begins_leave_before_it_returns,
            writes_behind_a_failed_save_are_answered_before_the_drain_returns,
            replies_of_activations_fenced_before_a_drain_leave_before_it_returns,
            outcomes_for_a_retiring_grain_leave_before_the_drain_returns,
            outcomes_between_drained_grains_leave_before_the_drain_returns,
            drains_wait_for_outcomes_sent_on_for_a_retiring_grain,
            silo_only_requests_to_a_grain_retiring_from_a_draining_silo_come_back,
            outcomes_for_a_grain_retiring_from_a_draining_silo_reach_its_next_activation,
            drains_past_their_window_answer_waiting_senders,
            drains_report_failed_final_saves,
            drains_report_turns_lost_to_a_refused_save,
            drains_report_turns_lost_to_a_refused_clear,
            drains_report_turns_lost_to_a_refused_flush,
            drains_do_not_report_refused_turns_without_deferred_ones,
            drains_dropped_early_lose_nothing,
            drains_dropped_while_handing_on_lose_nothing,
            messages_beyond_a_retiring_grains_mailbox_arrive_once,
            drains_past_their_window_give_up_what_they_still_hand_on,
            drains_of_the_last_host_give_parked_messages_up_together,
            stale_locations_are_forwarded,
            calls_leave_a_hung_holder_once_its_location_lapsed,
            drained_silos_are_named_no_more,
            drains_during_a_directory_outage_leave_once_it_answers,
            drains_begun_during_a_directory_outage_show_once_it_answers,
            drains_past_their_window_still_leave_the_directory,
            silos_that_lose_their_lease_fence_their_grains,
            silos_whose_lease_lapsed_fence_at_once,
            silos_whose_lease_lapsed_fence_before_they_advertise,
            silos_that_miss_the_answer_about_a_lapse_fence_with_the_next,
            superseded_silos_stay_fenced_until_the_later_run_left,
            drains_of_superseded_silos_end,
            silos_whose_renewals_hang_fence_in_time,
            draining_silos_whose_directory_hangs_fence_in_time,
            drains_past_their_window_stop_asking_a_directory_that_hangs,
            draining_silos_renew_their_lease_while_the_word_of_it_hangs,
            silos_renewing_as_their_lease_ends_serve_again,
            silos_renew_their_lease_while_advertisements_hang,
            draining_silos_renew_their_lease_while_advertisements_hang,
            silos_whose_lease_lapsed_are_found_again_at_once,
            drains_return_while_the_word_of_them_hangs,
            fenced_silos_serve_nothing_more,
            fenced_silos_claim_again_before_following_closed_activations,
            fenced_activations_hand_their_queued_requests_on,
            fenced_activations_finish_reads_and_save_deferred_turns,
            fenced_activations_finish_the_reads_they_run,
            claims_answered_after_a_fence_are_made_again,
            grains_claimed_again_outlive_a_late_release,
            grains_claimed_twice_are_given_back,
            answers_to_an_earlier_claim_settle_nothing,
            claims_granted_while_fenced_are_given_back,
            unanswered_claims_do_not_keep_a_grain_on_a_draining_silo,
            activations_ending_while_the_directory_is_asked_leave_no_claim,
            draining_silos_keep_the_claims_of_fenced_turns,
            fenced_grains_are_served_again_once_claimed,
            activations_fenced_while_starting_serve_nothing,
            fences_pass_full_mailboxes,
            fenced_activations_serve_their_queue_within_the_window,
            fenced_activations_finish_their_reads_within_the_window,
            fenced_activations_stop_serving_at_the_deadline,
            write_turns_saved_after_the_claims_lapsed_get_no_reply,
            write_turns_cleared_after_the_claims_lapsed_get_no_reply,
            write_turns_saved_within_the_fence_margin_are_answered,
            late_saves_after_the_next_activation_saved_are_refused,
            late_saves_before_the_next_activation_saves_are_kept,
            clears_after_a_late_first_save_are_refused,
            fenced_activations_defer_no_more_turns,
            drains_report_deferred_turns_saved_after_the_claims_lapsed,
            leftovers_reach_the_next_activation_on_another_silo,
            leftovers_given_up_while_cut_off_are_reported,
            senders_wait_out_the_fence_of_the_silo_holding_their_grain,
            activations_started_while_fenced_serve_nothing,
            requests_that_started_activations_while_fenced_are_served_once,
            activations_following_one_still_ending_serve_nothing_once_fenced,
            requests_queued_behind_an_ending_activation_are_served_once_fenced,
            fences_reach_activations_while_their_activator_waits_for_the_spawner,
            fences_reach_activations_while_their_activator_waits_for_the_directory,
            grains_no_silo_hosts_are_undelivered,
            pooled_and_pinned_grains_answer_other_silos,
            capabilities_are_never_advertised,
            frames_forwarded_too_often_are_reported,
            outcomes_cross_silos,
            calls_into_grains_that_cannot_start_elsewhere_are_refused,
            outcomes_reach_grains_on_other_silos,
            reminders_reach_grains_on_other_silos,
            reminders_follow_their_grain_to_another_silo,
            periodic_reminders_reach_grains_on_other_silos,
            stopped_reminders_stay_silent_across_silos,
            a_reminder_started_again_after_a_move_fires_once,
            a_reminder_stopped_from_another_silo_stops,
            a_reminder_started_again_replaces_the_schedule,
            a_reminder_started_again_after_its_silo_drained_fires_once,
            stopped_reminders_leave_no_grain_no_claim_no_stored_value,
            fired_one_shots_leave_nothing,
            stops_from_another_silo_miss_reminders_kept_in_per_silo_stores,
            stops_from_another_silo_win_with_a_shared_store,
            reminders_whose_due_finds_their_silo_drained_still_fire,
            one_shots_armed_on_a_drained_silo_fire_once,
            periodic_reminders_keep_their_schedule_across_a_drain,
            reminders_firing_while_their_silo_drains_keep_firing,
            stops_sent_after_a_drain_win,
            reminders_of_many_grains_all_move_at_a_drain,
            reminders_armed_as_their_silo_drains_fire_once,
            reminders_of_a_drained_silo_with_its_own_store_are_lost,
            drains_count_no_reminders_that_ended_before,
            reminders_of_a_drain_cut_short_still_fire_once,
            reminders_whose_hand_over_waits_past_the_window_still_fire,
            last_silos_drain_while_reminders_are_armed,
            reminders_of_a_silo_cut_off_for_good_fire_elsewhere,
            last_silos_drain_cleanly_as_a_reminder_fires,
            last_silos_tell_of_the_reminders_that_end_with_them,
            silos_joining_as_the_last_one_drains_take_its_reminders,
            drains_keep_reminders_while_the_directory_is_silent,
            drains_count_the_wait_for_a_silo_from_when_the_directory_answers,
            drains_free_grains_whose_release_was_lost,
            last_silos_drain_although_a_release_was_lost,
            last_silos_left_fenced_drain_while_reminders_are_armed,
            reminders_of_many_grains_move_through_a_narrow_directory,
            stops_from_another_silo_win_while_the_reminder_s_grain_is_busy,
            stops_win_while_the_reminder_s_grain_is_busy_elsewhere,
            one_shots_given_up_are_reported,
            firings_whose_turn_fails_are_delivered_again,
            firings_whose_turn_fails_elsewhere_are_delivered_again,
            reminders_moved_onto_a_full_clock_still_fire,
            reminders_due_while_their_silo_is_fenced_fire_once,
            reminders_due_while_their_silo_stays_fenced_past_the_response_timeout_fire_once,
            periodic_reminders_keep_firing_across_a_fence,
            subscribers_hear_items_from_other_silos,
            items_for_unknown_subscribers_are_handed_over_again_when_lost,
            items_for_unknown_subscribers_are_handed_over_again_when_refused,
            items_for_remote_subscribers_are_handed_over_again_when_lost,
            items_for_unknown_subscribers_are_given_up_after_every_attempt,
            undecodable_calls_are_refused,
            hosted_grains_answer_other_silos,
            undecodable_one_way_frames_are_dropped,
            one_way_frames_the_holder_never_received_are_lost,
            one_way_frames_the_holder_never_received_are_lost_by_hosts,
            undelivered_one_way_frames_reach_the_new_holder,
            undelivered_one_way_frames_reach_the_new_holder_from_hosts,
            calls_the_holder_never_received_answer_no_outcome,
            moved_notices_for_grains_never_asked_about_are_ignored,
            moved_notices_from_silos_not_holding_the_grain_are_ignored,
            moved_notices_from_the_holder_redirect_calls,
            moved_notices_do_not_make_a_location_trusted_longer,
            calls_the_holder_never_acknowledged_ask_the_directory_again,
            replies_to_calls_never_made_are_dropped,
            remote_senders_wait_for_slow_grains,
            remote_grains_that_stay_busy_hand_messages_back,
            places_are_kept_per_peer_and_come_back_when_dropped,
            calls_leave_while_every_place_to_their_peer_is_taken,
            calls_beyond_those_awaited_are_refused_on_their_silo,
            calls_dropped_at_their_link_hold_no_place_and_arrive_once_taken,
            calls_dropped_at_their_link_hold_no_place_and_are_not_handled_once_refused,
            places_given_back_to_a_full_calls_grain_come_back,
            calls_held_by_their_link_past_the_timeout_leave_once,
            one_way_messages_held_by_their_link_past_the_timeout_leave_once,
            one_way_messages_whose_link_fails_after_taking_them_leave_once,
            one_way_frames_unconfirmed_on_the_way_to_the_holder_are_lost,
            one_way_frames_unconfirmed_on_the_way_to_the_holder_are_lost_by_hosts,
            calls_their_link_never_confirmed_ask_the_directory_again,
            senders_beyond_every_place_wait_and_are_served_once,
            calls_beyond_the_room_of_a_grain_elsewhere_are_all_served_once,
            calls_to_a_full_grain_elsewhere_are_refused_at_the_response_timeout,
            calls_refused_by_a_full_grain_elsewhere_are_never_handled,
            calls_lost_on_their_way_get_no_reply,
            calls_refused_once_sent_again_are_refused,
            calls_sent_on_and_then_refused_answer_their_first_sender,
            outcomes_of_calls_their_link_never_confirmed_come_as_no_reply,
            places_to_all_peers_together_are_capped_and_shared,
            replies_cross_full_lanes_back_to_their_caller,
            senders_waiting_for_a_place_to_a_silo_that_stays_fenced_reach_the_next_holder,
            senders_waiting_for_a_place_to_a_draining_silo_lose_nothing,
            silos_drawing_the_same_call_ids_answer_each_other,
            claims_answered_while_the_spawner_is_full_are_not_lost,
            outcomes_answered_while_the_spawner_is_full_are_not_lost,
            replies_to_other_silos_while_the_spawner_is_full_are_answered,
            replies_waiting_at_a_full_link_hold_up_no_refusal,
            calls_nobody_here_serves_are_declined_while_the_spawner_is_full,
        );
    };
    ($harness:ty, room) => {
        $crate::conformance_tests!(@executor $harness;
            tasks_the_executor_has_no_room_for_run_later,
            grains_the_executor_has_no_room_for_are_activated_later,
            items_the_executor_has_no_room_for_are_delivered_later,
            outcomes_the_executor_has_no_room_for_arrive_later,
            outcomes_reach_pinned_grains_without_a_task,
            lone_silos_hear_of_outcomes_nothing_takes,
            calls_handed_back_have_no_outcome,
            calls_without_room_for_their_task_are_refused,
            frames_whose_task_ends_unheard_may_have_been_taken,
            calls_the_executor_has_no_room_for_are_answered_later,
            drains_return_although_the_executor_is_gone,
            drivers_queue_waiting_tasks_or_hand_them_back,
            replies_nobody_has_room_to_decode_arrive,
            refusals_waiting_at_a_full_link_hold_up_no_frame,
            frames_overdue_in_the_spawner_reach_no_grain,
            returned_frames_overdue_in_the_spawner_reach_no_grain,
            frames_overdue_in_the_spawner_are_not_sent_on,
            outcomes_nobody_has_room_to_carry_arrive_later,
            items_a_full_spawner_has_no_room_for_are_delivered_once,
            items_offered_again_before_a_late_turn_are_heard_once,
            items_for_unknown_types_offered_again_before_a_late_turn_are_heard_once,
            items_the_spawner_takes_no_task_for_are_reported_refused,
            items_an_unknown_type_declines_are_reported_refused,
            items_a_remote_type_declines_are_reported_refused,
            items_a_subscriber_declines_are_reported_refused,
            items_that_may_have_reached_an_unknown_type_are_reported_lost,
            items_that_may_have_reached_a_remote_type_are_reported_lost,
            items_that_may_have_reached_a_subscriber_are_reported_lost,
            items_that_cannot_be_encoded_are_reported,
            hosted_subscribers_the_fanout_does_not_know_hear_items,
            items_a_fence_holds_back_are_reported_fenced,
        );
        $crate::conformance_tests!(@starting $harness;
            lone_silos_run_no_task_to_find_grains_elsewhere,
            silos_without_room_for_an_activator_do_not_start,
        );
    };
    ($harness:ty, queues) => {
        $crate::conformance_tests!(@answers $harness;
            calls_given_up_tell_their_first_sender_whether_they_ran,
            outcomes_of_calls_given_up_come_once,
            grains_hear_what_became_of_calls_their_peer_did_not_take,
            silos_that_decline_a_call_give_no_outcome,
            drains_wait_for_the_outcome_of_a_call_a_peer_declines,
            leftovers_their_link_never_confirmed_are_lost,
            expired_calls_are_refused_by_every_kind_of_grain,
            quick_replies_come_in_the_answer_to_their_call,
            slow_replies_come_in_a_frame_after_the_receipt,
            calls_that_are_declined_wait_for_no_reply,
            drains_wait_for_a_reply_in_the_hand_of_a_link,
            replies_an_answer_did_not_carry_leave_once_in_a_frame,
            replies_handed_back_to_a_full_spawner_leave_in_a_frame,
            calls_whose_answer_is_lost_run_once,
            replies_to_calls_sent_on_go_to_their_caller,
            calls_a_silo_sends_on_wait_for_no_reply,
            calls_on_their_way_elsewhere_wait_for_no_reply,
            replies_in_answers_free_what_their_call_held,
        );
        $crate::conformance_tests!(@blocking $harness;
            blocking_work_gives_its_value,
            blocking_work_beyond_the_pool_waits_its_turn,
            blocking_work_goes_on_while_its_silo_drains,
        );
        $crate::conformance_tests!(@full $harness;
            calls_to_a_full_grain_are_told_so,
            replies_pass_requests_offered_over_a_link_with_few_slots,
            messages_that_expire_waiting_for_a_slot_of_a_link_never_run,
            replies_pass_outcomes_for_a_full_grain_over_a_link_with_few_slots,
            calls_a_silo_cannot_take_are_told_so,
            calls_to_a_grain_that_never_starts_are_told_so,
            calls_that_meet_a_closed_mailbox_reach_the_next_activation,
            calls_sent_on_are_refused_while_their_caller_still_waits,
            calls_sent_on_unconfirmed_get_no_reply_in_time,
            calls_queued_as_their_caller_stops_waiting_still_run,
            messages_pass_while_their_silo_sends_others_on,
            messages_a_silo_could_not_send_on_are_refused_once,
            calls_tell_how_long_their_caller_waits,
            calls_handed_over_tell_how_long_their_caller_waits,
            calls_nobody_takes_over_are_refused_while_their_caller_waits,
            calls_that_waited_for_a_link_say_what_is_left_of_their_wait,
            calls_that_waited_for_a_link_say_what_is_left_of_their_time_to_live,
            items_no_task_can_hand_to_unknown_subscribers_are_reported_refused,
        );
        $crate::conformance_tests!(@held_back $harness;
            posts_peers_decline_are_reported_by_the_last_answer,
            messages_sent_on_are_reported_by_the_last_answer,
            outcomes_peers_decline_are_reported_by_the_last_answer,
            outcomes_of_calls_answered_here_are_reported_for_what_kept_them,
            losses_keep_their_name_while_the_directory_is_silent,
            frames_first_sent_on_during_a_drain_are_reported_for_it,
            items_for_unknown_types_wait_out_a_fence_of_their_silo,
            items_for_unknown_types_wait_out_a_drain_of_their_last_host,
        );
        $crate::conformance_tests!(@queues $harness;
            calls_to_a_full_grain_elsewhere_are_served_once_it_has_room,
            calls_shorter_than_the_margin_are_served_once_there_is_room,
            calls_to_a_grain_elsewhere_that_stays_full_are_refused_at_the_end,
            calls_refused_as_room_appears_never_run,
            full_grains_hold_up_no_idle_grain_of_their_silo,
            grains_that_call_each_other_while_full_go_on_after_their_deadline,
            calls_waiting_for_a_full_grain_follow_it_home_from_a_drained_silo,
            calls_to_a_full_grain_take_turns_in_order,
            attempts_to_a_full_grain_elsewhere_take_no_turn,
            calls_that_time_out_hear_whether_they_were_away,
            offered_calls_a_fence_holds_back_are_refused_and_never_sent,
            waiting_calls_follow_a_grain_a_fenced_silo_lost,
            waiting_calls_wait_for_room_at_home_too,
            calls_waiting_for_a_grain_whose_silo_crashed_end_in_time,
            offers_whose_receipts_are_lost_keep_their_turns,
            calls_nobody_waits_for_get_no_turn,
            calls_sent_on_to_a_full_grain_wait_on_the_silo_that_sent_them,
            drains_wait_for_calls_kept_for_a_full_grain,
            drains_wait_for_offers_whose_receipt_is_late,
            offers_a_link_refuses_keep_their_place,
            own_offers_a_link_refuses_free_their_turn,
            own_offers_a_link_refuses_keep_their_place,
            offers_refused_once_their_caller_left_free_their_turn,
            offers_taken_once_their_caller_left_keep_their_turn,
            sends_to_a_full_grain_hold_up_no_idle_grain,
            sends_to_a_full_grain_take_turns_with_calls,
            senders_that_leave_the_queue_take_no_turn,
            waiting_sends_follow_a_grain_a_fenced_silo_lost,
            sends_waiting_for_a_full_grain_follow_it_home_from_a_drained_silo,
            waiting_sends_wait_for_room_at_home_too,
            offers_overdue_in_the_spawner_give_their_turn_back,
            drains_wait_for_sends_to_a_full_grain,
            drains_give_up_firings_that_wait_for_a_full_grain,
            sends_whose_receipt_is_late_are_reported_once,
            offered_sends_that_come_back_keep_their_end,
            sends_that_waited_for_a_place_keep_their_end,
            sends_with_time_left_outlast_a_fence_after_a_full_grain,
            drains_wait_for_sends_their_links_still_have,
            outcomes_for_a_full_grain_wait_there,
            calls_into_a_grain_that_stays_full_end_refused,
            offers_answered_with_an_outcome_give_their_turn_back,
            sends_wait_one_response_timeout_in_all,
            sends_sent_on_to_a_full_grain_wait_on_the_silo_that_sent_them,
            sends_given_up_as_room_appears_never_arrive,
            requests_past_the_limit_of_an_ingress_wait_or_are_refused,
            requests_sent_on_count_until_they_left,
            outcomes_past_the_limit_of_an_ingress_hold_up_no_request,
            sends_past_the_limit_of_an_ingress_end_with_their_time,
            messages_let_through_by_an_ingress_wait_one_response_timeout_in_all,
            messages_let_through_to_another_silo_leave_within_one_response_timeout,
            offers_past_the_limit_of_an_ingress_arrive_once,
            drains_lose_nothing_past_the_limit_of_an_ingress,
            messages_past_the_limit_of_an_ingress_leave_with_its_drain,
            drains_give_up_firings_past_the_limit_of_their_ingress,
            firings_a_full_grain_elsewhere_refuses_are_reported_once,
        );
        $crate::conformance_tests!(@delivery $harness;
            messages_outlast_activations_that_idle_out,
            messages_missing_idle_activations_end_at_the_deadline,
            grains_that_never_start_refuse_after_every_attempt,
        );
        $crate::conformance_tests!(@timeouts $harness;
            calls_that_waited_for_room_here_end_after_one_timeout,
            replies_already_here_are_returned_after_the_timeout,
            calls_their_link_took_late_end_after_one_timeout,
            replies_that_overtake_their_links_answer_are_heard,
            items_for_unknown_types_are_given_up_after_one_timeout,
        );
        $crate::conformance_tests!(@firings $harness;
            one_shots_whose_reply_exceeds_the_frame_limit_fire_once,
            firings_whose_turn_outlasts_the_response_timeout_run_once,
            firings_that_may_still_run_are_not_repeated_before_the_ack_wait,
            firings_nobody_hears_of_are_repeated_after_the_ack_wait,
            firings_that_expire_on_another_silo_are_not_handled,
            reminders_started_from_another_silo_expire,
            messages_a_silo_cannot_decode_wait_for_one_that_can,
            reminders_given_up_are_reported_by_silos_that_cannot_decode_them,
            silos_that_only_reach_a_grain_never_hold_its_reminders,
            drains_end_when_only_silos_that_reach_a_grain_are_left,
            starts_for_grains_no_silo_hosts_are_refused,
            grains_placed_as_others_live_only_where_those_may,
        );
        $crate::conformance_tests!(@refusals $harness;
            requests_behind_a_refused_save_run_once,
            requests_behind_a_refused_clear_run_once,
            requests_behind_a_refused_flush_run_once,
            messages_for_a_grain_that_cannot_be_loaded_are_reported,
            messages_for_a_grain_that_cannot_be_activated_are_reported,
            requests_behind_a_save_lost_to_a_takeover_reach_the_new_holder,
            messages_handed_on_and_never_confirmed_are_reported_lost,
            drains_wait_for_what_a_refused_save_left_behind,
            drains_of_a_lone_silo_give_up_what_a_refused_save_left,
            repeated_drains_wait_for_what_a_refused_save_left_behind,
            messages_a_fence_keeps_after_a_refused_save_are_reported_fenced,
            requests_behind_a_refused_save_outlast_activations_that_never_start,
            bursts_for_grains_that_cannot_be_loaded_are_all_reported,
        );
    };
    ($harness:ty, recovery) => {
        $crate::conformance_tests!(@replay $harness;
            entries_run_in_order_and_share_saves,
            entries_stay_settled_after_a_reset,
            entries_stay_settled_after_a_clear,
            grains_that_settled_nothing_are_cleared,
            entries_that_clear_their_grain_are_settled,
            entries_that_change_nothing_are_settled,
            attempts_run_beside_no_other_read,
            drains_end_attempts_between_entries,
            channels_settle_apart,
            attempts_save_what_was_deferred_before,
            entries_behind_a_refused_save_run_again,
            entries_that_fail_are_settled,
            expired_entries_end_their_attempt,
            attempts_given_up_pass_no_expired_entry,
            undecodable_entries_hold_up_only_those_behind,
            fences_end_attempts_between_entries,
            entries_saved_late_are_not_claimed_as_settled,
            entries_whose_save_is_answered_late_are_not_claimed_as_settled,
            attempts_end_at_their_limit,
            attempts_behind_a_refused_save_are_not_handed_on,
            attempts_for_a_grain_that_cannot_be_loaded_end,
            attempts_at_a_drain_are_not_run_elsewhere,
            messages_before_and_after_a_drain_outlast_a_refused_save,
            attempts_for_a_grain_that_a_drain_moves_run_there,
            unsaved_entries_are_not_lost_by_a_drain,
            attempts_for_grains_elsewhere_settle,
            attempts_whose_answer_is_lost_settle_once,
            attempts_slower_than_a_reply_run_once,
            attempts_follow_a_grain_that_moved,
            attempts_queued_at_a_drain_elsewhere_run_once,
            attempts_for_a_silo_that_drained_find_the_next,
            attempts_from_elsewhere_that_waited_too_long_run_nothing,
            attempts_nobody_serves_are_not_reported,
            attempts_from_a_former_holder_run,
            attempts_without_an_answer_look_for_their_grain,
            attempts_a_link_refuses_leave_nothing,
            attempts_too_large_for_a_link_do_not_leave,
            grains_that_settle_nothing_say_why,
            attempts_that_waited_too_long_run_nothing,
            attempts_from_elsewhere_run_and_are_answered,
            entries_expire_while_their_task_waits,
            unreadable_attempts_are_answered_and_not_reported,
            attempts_are_not_sent_on,
            attempts_from_elsewhere_wait_for_room,
            drains_answer_attempts_from_elsewhere,
            fenced_silos_answer_attempts_at_once,
        );
        $crate::conformance_tests!(@channel $harness;
            stored_messages_run_in_order,
            refused_saves_run_stored_messages_again,
            a_next_life_runs_what_a_crash_left,
            a_held_message_waits_until_it_is_deleted,
            a_newer_silo_runs_what_an_older_one_held,
            a_next_life_repeats_deferred_turns,
            a_lost_answer_repeats_no_message,
            a_slow_turn_runs_once,
            a_message_that_is_never_saved_holds_up_its_grain_alone,
            messages_for_a_full_grain_elsewhere_are_stored,
            stored_messages_cross_small_frames,
            a_message_too_large_for_a_frame_is_held,
            a_failing_log_tells_what_it_stored,
            a_log_replaced_as_it_is_read_has_its_messages_run,
            a_next_life_runs_no_expired_message,
            a_message_that_expires_behind_another_does_not_run,
            a_message_that_expires_as_its_attempt_waits_does_not_run,
            a_silo_without_a_wall_clock_stores_nothing_that_expires,
            messages_out_of_a_drained_mailbox_run_once,
            messages_out_of_a_fenced_mailbox_take_effect_once,
            a_full_line_refuses_the_next_message,
            a_drained_silo_has_its_messages_run_elsewhere,
            a_drain_waits_for_messages_run_elsewhere,
            a_drained_silo_keeps_what_no_other_can_run,
            a_held_message_cuts_no_drain_short,
            messages_for_grains_no_longer_hosted_are_held,
            a_message_runs_once_a_silo_hosts_its_grain_again,
            a_silo_that_hosts_a_grain_in_time_has_nothing_told,
            attempts_during_a_drain_elsewhere_stay_open,
            attempts_for_grains_no_longer_hosted_say_so,
            a_silent_log_holds_up_no_drain,
            a_drain_does_not_vouch_for_an_unread_log,
            channels_that_cannot_work_start_no_silo,
            a_silo_without_a_channel_needs_no_codec,
            a_message_nothing_here_can_run_is_not_stored,
        );
        $crate::conformance_tests!(@topics $harness;
            clean_drains_leave_no_item_waiting_for_its_next_offer,
            clean_drains_wait_for_offers_started_after_they_counted,
            drains_end_despite_a_subscriber_that_never_takes_its_item,
            drains_of_the_last_silo_tell_of_an_item_under_way,
            drains_tell_of_an_item_given_up_while_they_wait,
            items_a_window_cut_off_are_heard_before_the_next_clean_drain,
            delisted_types_cost_items_nothing,
            delisted_types_are_heard_again_once_one_subscribes,
            silos_delist_types_they_do_not_reach,
            sourced_items_a_fence_refuses_are_reported,
            sourced_items_a_fenced_silo_hands_out_wait_for_another,
            sourced_items_are_done_despite_a_mute_subscriber,
            sourced_items_are_done_once_every_subscriber_answered,
            sourced_items_are_done_while_a_subscribers_silo_drains,
            sourced_items_of_a_silo_that_crashes_reach_every_subscriber,
            sourced_items_survive_a_clean_stop_once,
            sourced_items_wait_for_a_subscriber_whose_silo_crashes,
            sourced_items_wait_for_the_silo_keeping_their_subscribers,
            sourced_items_wait_out_a_fence_on_their_subscribers_silo,
            sourced_items_without_subscribers_are_done,
            sourced_subscribers_may_use_the_topic_as_they_hear,
            sourced_topics_need_a_store_that_outlives_the_silo,
        );
        $crate::conformance_tests!(@drains $harness;
            drains_wait_for_turns_nobody_awaits,
            drains_outlast_slow_turns_while_others_finish,
            drains_end_at_their_window_while_an_activator_waits,
            drains_wait_for_what_pinned_grains_queue,
            drains_past_their_window_report_what_pinned_grains_queue,
            drains_report_what_pinned_grains_send_after_they_counted,
            idle_silos_drain_cleanly,
            drains_wait_until_peers_took_what_links_carry,
            drains_send_again_what_peers_decline_meanwhile,
            drains_are_cut_short_by_frames_no_link_settles,
            drains_wait_for_what_links_carry_despite_a_stuck_item,
            drains_are_cut_short_when_their_time_passes_as_a_message_leaves,
            drains_return_although_an_activator_was_busy_as_a_grain_retired,
            drains_send_again_the_outcomes_peers_decline,
            drains_wait_for_outcomes_the_spawner_had_no_room_for,
            outcomes_beyond_the_mailbox_of_the_spawner_arrive,
            outcomes_beyond_the_mailbox_of_a_spawner_pinned_by_key_arrive,
            outcomes_reach_pinned_grains_past_a_full_spawner,
            drains_wait_for_outcomes_beyond_the_mailbox_of_the_spawner,
            drains_wait_for_replies_the_spawner_had_no_room_for,
            drains_are_cut_short_by_outcomes_given_up_on_their_way,
            outcomes_wait_behind_no_request_in_flight,
            drains_wait_for_outcomes_of_the_last_turns_of_pinned_grains,
            drains_hand_outcomes_to_grains_that_retired,
            drains_hand_outcomes_to_grains_gone_idle,
            drains_hand_outcomes_to_grains_other_than_the_caller,
            drains_hand_over_the_outcomes_of_calls_outcomes_make,
            drains_report_turns_on_outcomes_the_store_refused,
            drains_end_although_outcomes_go_on_calling,
            drains_past_their_window_give_up_later_outcomes,
            drains_after_one_cut_short_hand_over_its_outcomes,
            last_silos_hand_outcomes_to_their_grains,
            last_silos_that_drain_at_once_hand_over_outcomes,
            silos_joining_as_the_last_one_drains_take_its_outcomes,
            last_silos_give_up_outcomes_past_their_window,
            drains_past_their_window_keep_the_claims_of_running_turns,
            drains_past_their_window_withdraw_what_they_advertise,
            grains_whose_turn_outlasts_a_drain_move_once_their_claim_lapsed,
            drains_past_their_window_fence_without_their_directory,
            drains_after_one_that_a_turn_outlasted_wait_for_it,
            drains_are_cut_short_by_messages_no_silo_takes,
            drains_are_cut_short_by_calls_no_silo_takes,
            drains_give_up_acknowledgements_no_silo_takes_without_waiting,
            drains_give_up_acknowledgement_frames_their_last_host_declined,
            drains_give_up_dues_no_silo_takes_without_waiting,
            drains_give_up_firings_no_silo_takes_without_waiting,
            drains_wait_for_messages_taken_in_as_a_firing_is,
            calls_into_for_a_retiring_grain_run_on_its_next_silo,
            outcomes_wait_out_a_drain_on_silos_that_do_not_know_their_grain,
            acknowledgements_wait_out_the_drain_of_another_silo,
            drains_give_up_firings_their_last_host_fenced,
            drains_give_up_firings_their_last_host_had_no_room_for,
            drains_give_up_dues_their_last_host_declined,
            drains_give_up_acknowledgement_frames_no_silo_takes,
            drains_hand_acknowledgements_to_the_silo_of_their_grain,
            fenced_drains_wait_for_the_lookups_they_asked,
            fenced_drains_ask_again_for_a_lookup_without_an_answer,
        );
        $crate::conformance_tests!(@losses $harness;
            drains_at_once_both_tell_of_a_message_given_up,
            drains_wait_for_what_an_earlier_one_hands_on,
            drains_at_once_that_lose_nothing_end_cleanly,
            drains_outwait_the_window_of_an_earlier_one,
            drains_outwait_the_lookups_an_earlier_one_leaves,
            drains_tell_of_turns_lost_before_their_first_poll,
            drains_tell_of_messages_behind_a_refused_save,
            drains_tell_of_messages_to_a_grain_that_does_not_load,
            drains_do_not_tell_of_firings_for_a_grain_that_does_not_load,
            drains_tell_of_messages_to_a_grain_whose_first_save_is_refused,
            drains_do_not_tell_of_messages_given_up_before_them,
            drains_hand_on_for_more_grains_than_a_channel_holds,
            drains_count_more_unsaved_grains_than_a_channel_holds,
        );
        $crate::conformance_tests!(@elsewhere $harness;
            silos_pinning_a_grain_reach_those_pinned_elsewhere,
            outcomes_reach_grains_pinned_elsewhere,
            outcomes_leave_a_silo_whose_spawner_is_gone,
            silos_in_a_cluster_need_a_spawner,
            reminders_reach_grains_pinned_elsewhere,
            items_reach_grains_pinned_elsewhere,
            grains_nobody_pins_are_refused_alike,
            silos_that_pin_grains_forget_where_others_live_as_configured,
            capabilities_pinned_elsewhere_are_not_looked_for,
            lone_silos_refuse_grains_they_do_not_pin_at_once,
            silos_naming_each_other_for_a_grain_end_its_messages,
            grains_remembered_on_a_silo_that_pins_others_are_found,
            senders_wait_for_a_grain_whose_silo_drains,
            silos_that_reached_grains_pinned_elsewhere_drain_cleanly,
        );
        $crate::conformance_tests!(@leaving $harness;
            callers_of_stateless_grains_move_on_from_a_silo_that_drains,
            callers_of_stateless_grains_are_served_by_the_last_silo_hosting_them,
            callers_of_stateless_grains_are_served_despite_a_silent_directory,
            requests_of_peers_start_one_activation_on_a_full_spawner,
            one_way_messages_after_a_drain_wait_for_the_next_host,
            one_way_messages_after_a_drain_are_reported_at_their_deadline,
            drains_end_clean_under_a_stream_of_one_way_messages,
            outcomes_reach_a_silo_until_its_drain_ends,
            silos_take_no_one_way_messages_after_a_drain_cut_short,
            silos_take_no_one_way_messages_after_a_dropped_drain,
            silos_that_drained_send_on_what_lives_elsewhere,
            messages_sent_on_are_tried_until_their_deadline,
            drains_wait_for_what_no_silo_hosts_yet,
        );
        $crate::conformance_tests!(@cluster $harness;
            silos_say_which_grains_each_serves_by_itself,
            messages_reach_every_silo_serving_their_grain,
            silos_serving_a_grain_later_are_sent_to,
            silent_silos_are_sent_no_more_messages_to_a_pool,
            sets_of_silos_that_were_all_given_up_are_looked_up_again,
            full_pools_pass_messages_on_to_pools_with_room,
            messages_that_every_pool_is_full_for_are_refused,
            silos_use_their_own_pool_even_when_it_is_full,
            drains_of_one_silo_serving_a_grain_lose_no_message,
            messages_sent_on_go_to_another_silo_than_their_sender,
            one_way_messages_sent_on_do_not_go_back_to_a_silo_that_drains,
            one_way_messages_sent_on_go_where_their_grain_is_virtual,
            one_way_messages_sent_on_to_a_retiring_grain_run_once,
            one_way_messages_handed_back_to_a_silo_that_drains_run_once,
            one_way_messages_passed_back_by_draining_silos_run_once,
            messages_between_draining_silos_run_once_whatever_the_directory_names,
            messages_between_the_last_silos_are_given_up_for_the_drain,
            outcomes_between_the_last_silos_run_on_one_of_them,
            drains_passing_a_message_back_end_with_their_window,
            drains_wait_for_calls_sent_on_until_a_silo_took_them,
            drains_wait_for_the_notice_that_a_call_sent_on_failed,
            drains_are_cut_short_when_the_notice_of_a_failed_call_is_lost,
            draining_silos_rest_before_a_message_is_passed_again,
            messages_sent_on_by_a_draining_silo_run_where_they_arrive,
            messages_sent_on_overtake_the_answer_to_an_older_claim,
        );
        $crate::conformance_tests!(@open $harness;
            calls_are_answered_only_to_their_sender =>
                "open: a call's answer goes to the silo its Frame::peer names (router lane 2 strips it at the border)",
            replies_come_only_from_the_peer_called =>
                "open: any peer that saw a call's id can answer it (router lane 2 re-mints ids at the border)",
            outcomes_nobody_awaits_are_dropped =>
                "open: an outcome frame reaches a grain that made no call (router lane 2 takes outcomes only under tokens it minted)",
            continuations_of_strangers_are_not_followed =>
                "open: a peer's continuation sends one grain's reply to another (router lane 2 re-mints continuations at the border)",
            replayed_frames_run_once =>
                "open by design: a frame sent twice runs twice among members, who trust each other; the router refuses transports that allow replay",
            messages_taken_in_as_a_window_passes_are_all_accounted_for =>
                "open: cannot be made deterministic: a sender holding reserved room when a drain gives its mailbox up is only possible across threads, which no harness here runs",
            messages_to_a_retired_grain_keep_their_order =>
                "open: a message sent once the activation ended overtakes those still handed on (an accepted limit)",
        );
    };
    (@open $harness:ty; $($scenario:ident => $reason:literal),* $(,)?) => {
        $(
            #[test]
            #[ignore = $reason]
            fn $scenario() {
                <$harness as $crate::Harness>::run(
                    $crate::$scenario::<$harness>,
                );
            }
        )*
    };
    (@executor $harness:ty; $($scenario:ident),* $(,)?) => {
        $(
            #[test]
            fn $scenario() {
                <$harness as $crate::Harness>::run(
                    $crate::executor::$scenario::<$harness>,
                );
            }
        )*
    };
    (@starting $harness:ty; $($scenario:ident),* $(,)?) => {
        $(
            #[test]
            fn $scenario() {
                <$harness as $crate::Harness>::run(
                    $crate::starting::$scenario::<$harness>,
                );
            }
        )*
    };
    (@answers $harness:ty; $($scenario:ident),* $(,)?) => {
        $(
            #[test]
            fn $scenario() {
                <$harness as $crate::Harness>::run(
                    $crate::answers::$scenario::<$harness>,
                );
            }
        )*
    };
    (@blocking $harness:ty; $($scenario:ident),* $(,)?) => {
        $(
            #[test]
            fn $scenario() {
                <$harness as $crate::Harness>::run(
                    $crate::blocking::$scenario::<$harness>,
                );
            }
        )*
    };
    (@full $harness:ty; $($scenario:ident),* $(,)?) => {
        $(
            #[test]
            fn $scenario() {
                <$harness as $crate::Harness>::run(
                    $crate::full::$scenario::<$harness>,
                );
            }
        )*
    };
    (@held_back $harness:ty; $($scenario:ident),* $(,)?) => {
        $(
            #[test]
            fn $scenario() {
                <$harness as $crate::Harness>::run(
                    $crate::held_back::$scenario::<$harness>,
                );
            }
        )*
    };
    (@queues $harness:ty; $($scenario:ident),* $(,)?) => {
        $(
            #[test]
            fn $scenario() {
                <$harness as $crate::Harness>::run(
                    $crate::queues::$scenario::<$harness>,
                );
            }
        )*
    };
    (@delivery $harness:ty; $($scenario:ident),* $(,)?) => {
        $(
            #[test]
            fn $scenario() {
                <$harness as $crate::Harness>::run(
                    $crate::delivery::$scenario::<$harness>,
                );
            }
        )*
    };
    (@timeouts $harness:ty; $($scenario:ident),* $(,)?) => {
        $(
            #[test]
            fn $scenario() {
                <$harness as $crate::Harness>::run(
                    $crate::timeouts::$scenario::<$harness>,
                );
            }
        )*
    };
    (@firings $harness:ty; $($scenario:ident),* $(,)?) => {
        $(
            #[test]
            fn $scenario() {
                <$harness as $crate::Harness>::run(
                    $crate::firings::$scenario::<$harness>,
                );
            }
        )*
    };
    (@refusals $harness:ty; $($scenario:ident),* $(,)?) => {
        $(
            #[test]
            fn $scenario() {
                <$harness as $crate::Harness>::run(
                    $crate::refusals::$scenario::<$harness>,
                );
            }
        )*
    };
    (@replay $harness:ty; $($scenario:ident),* $(,)?) => {
        $(
            #[test]
            fn $scenario() {
                <$harness as $crate::Harness>::run(
                    $crate::replay::$scenario::<$harness>,
                );
            }
        )*
    };
    (@channel $harness:ty; $($scenario:ident),* $(,)?) => {
        $(
            #[test]
            fn $scenario() {
                <$harness as $crate::Harness>::run(
                    $crate::replay::channel::$scenario::<$harness>,
                );
            }
        )*
    };
    (@topics $harness:ty; $($scenario:ident),* $(,)?) => {
        $(
            #[test]
            fn $scenario() {
                <$harness as $crate::Harness>::run(
                    $crate::topics::$scenario::<$harness>,
                );
            }
        )*
    };
    (@drains $harness:ty; $($scenario:ident),* $(,)?) => {
        $(
            #[test]
            fn $scenario() {
                <$harness as $crate::Harness>::run(
                    $crate::drains::$scenario::<$harness>,
                );
            }
        )*
    };
    (@losses $harness:ty; $($scenario:ident),* $(,)?) => {
        $(
            #[test]
            fn $scenario() {
                <$harness as $crate::Harness>::run(
                    $crate::losses::$scenario::<$harness>,
                );
            }
        )*
    };
    (@elsewhere $harness:ty; $($scenario:ident),* $(,)?) => {
        $(
            #[test]
            fn $scenario() {
                <$harness as $crate::Harness>::run(
                    $crate::elsewhere::$scenario::<$harness>,
                );
            }
        )*
    };
    (@leaving $harness:ty; $($scenario:ident),* $(,)?) => {
        $(
            #[test]
            fn $scenario() {
                <$harness as $crate::Harness>::run(
                    $crate::elsewhere::leaving::$scenario::<$harness>,
                );
            }
        )*
    };
    (@cluster $harness:ty; $($scenario:ident),* $(,)?) => {
        $(
            #[test]
            fn $scenario() {
                <$harness as $crate::Harness>::run(
                    $crate::$scenario::<$harness>,
                );
            }
        )*
    };
    (@tests $harness:ty; $($scenario:ident),* $(,)?) => {
        $(
            #[test]
            fn $scenario() {
                <$harness as $crate::Harness>::run(
                    $crate::$scenario,
                );
            }
        )*
    };
}
