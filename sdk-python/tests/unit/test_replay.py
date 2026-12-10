"""The replay driver against hand-built histories. No server, no threads, no asyncio."""
import asyncio
from datetime import timedelta

from conductor import ActivityError, NonRetryableError, workflow
from conductor._replay import run_workflow_task

from history import History, describe


def replay(workflow_cls, h: History) -> list[str]:
    result = run_workflow_task(workflow_cls, "wf-1", h.events)
    assert result.failure is None, f"{result.failure.type}: {result.failure.message}"
    return [describe(c) for c in result.commands]


def task_failure(workflow_cls, h: History):
    result = run_workflow_task(workflow_cls, "wf-1", h.events)
    assert result.failure is not None, "expected a workflow task failure"
    return result.failure


@workflow.defn
class Order:
    """charge → ship: the "v1" code that recorded the histories below."""

    async def run(self, order):
        receipt = await workflow.execute_activity("charge", order)
        return await workflow.execute_activity("ship", receipt)


# ---------- sequential steps ----------

def test_first_task_schedules_the_first_activity_with_the_workflow_input():
    assert replay(Order, History().start({"id": 7})) == ['activity 1 charge {"id":7}']


def test_recorded_results_are_returned_without_scheduling_again():
    h = History().start({"id": 7}).completed().activity(1, "charge").done(1, "r-1").task()

    assert replay(Order, h) == ['activity 2 ship "r-1"']


def test_workflow_completes_once_every_activity_has_a_result():
    h = (History().start({"id": 7}).completed().activity(1, "charge").done(1, "r-1")
         .task().completed().activity(2, "ship").done(2, {"shipped": True}).task())

    assert replay(Order, h) == ['complete {"shipped":true}']


def test_waiting_on_a_running_activity_produces_no_commands():
    # A workflow task triggered by something else (here: a signal) while charge is still running.
    h = History().start({"id": 7}).completed().activity(1, "charge").signal("ping").task()

    assert replay(Order, h) == []


def test_final_activity_failure_surfaces_as_activity_error_and_fails_the_workflow():
    h = History().start({"id": 7}).completed().activity(1, "charge").act_failed(1, "CardDeclined", "no funds").task()

    assert replay(Order, h) == ["fail ActivityError: CardDeclined: no funds"]


def test_workflow_code_can_catch_activity_errors():
    @workflow.defn
    class Forgiving:
        async def run(self, _):
            try:
                await workflow.execute_activity("charge")
            except ActivityError as e:
                return {"declined": e.type}

    h = History().start().completed().activity(1, "charge").act_failed(1, "CardDeclined", "no funds").task()

    assert replay(Forgiving, h) == ['complete {"declined":"CardDeclined"}']


def test_an_exception_in_workflow_code_fails_the_workflow_not_the_task():
    @workflow.defn
    class Broken:
        async def run(self, _):
            raise ValueError("bad input")

    assert replay(Broken, History().start()) == ["fail ValueError: bad input"]


def test_a_non_retryable_error_raised_by_workflow_code_fails_the_workflow_with_its_own_type():
    # A class name is language-specific; an explicit type is the portable contract (the Java testkit agrees).
    @workflow.defn
    class Rejecting:
        async def run(self, _):
            raise NonRetryableError("OrderFailed", "out of stock")

    assert replay(Rejecting, History().start()) == ["fail OrderFailed: out of stock"]


def test_run_may_take_no_argument_and_info_and_now_are_deterministic():
    @workflow.defn(name="Introspect")
    class Introspect:
        async def run(self):
            info = workflow.info()
            return {"id": info.workflow_id, "type": info.workflow_type, "now": workflow.now().isoformat()}

    # now() is the time of the current workflow task's WorkflowTaskStarted event, not the clock.
    assert replay(Introspect, History().start()) == [
        'complete {"id":"wf-1","type":"Introspect","now":"2027-01-15T08:00:02+00:00"}']


# ---------- parallel steps (gather) ----------

@workflow.defn
class TwoBranches:
    """Two branches with two steps each, run in parallel."""

    async def branch(self, name):
        first = await workflow.execute_activity(name + "1")
        return await workflow.execute_activity(name + "2", first)

    async def run(self, _):
        return await workflow.gather(self.branch("a"), self.branch("b"))


def test_gather_schedules_parallel_activities_in_one_workflow_task():
    assert replay(TwoBranches, History().start()) == ["activity 1 a1", "activity 2 b1"]


def test_parallel_branches_replay_deterministically_whichever_finishes_first():
    # b1 finished before a1, so b2 got seq 3. If replay applied all results at once (instead of in the
    # batches each worker saw), branch a would resume first and claim seq 3 for a2: non-determinism.
    h = (History().start().completed().activity(1, "a1").activity(2, "b1")
         .done(2, "B").task().completed().activity(3, "b2")
         .done(1, "A").task().completed().activity(4, "a2")
         .done(3, "BB").done(4, "AA").task())

    assert replay(TwoBranches, h) == ['complete ["AA","BB"]']


def test_gather_of_futures_returns_results_in_argument_order():
    @workflow.defn
    class FanOut:
        async def run(self, _):
            return await workflow.gather(*(workflow.execute_activity("square", n) for n in (1, 2, 3)))

    h = (History().start().completed().activity(1, "square").activity(2, "square").activity(3, "square")
         .done(3, 9).done(1, 1).done(2, 4).task())

    assert replay(FanOut, h) == ["complete [1,4,9]"]


# ---------- durable sleep ----------

@workflow.defn
class Nap:
    async def run(self, _):
        await workflow.sleep(timedelta(minutes=5))
        return await workflow.execute_activity("wake")


def test_sleep_starts_a_timer_then_continues_when_it_fires():
    h = History().start()
    assert replay(Nap, h) == ["start timer 1 300s"]

    h.completed().timer(1, "PT5M").signal("ping").task()
    assert replay(Nap, h) == []

    h.completed().fired(1).task()
    assert replay(Nap, h) == ["activity 2 wake"]


# ---------- wait for signal: the race (SPEC §6.8, same cases as the Java testkit) ----------

@workflow.defn
class Approval:
    """draft (seq 1) → wait for "approve" with a 1h timeout (seq 2) → publish or escalate (seq 3)."""

    async def run(self, topic):
        draft = await workflow.execute_activity("draft", topic)
        try:
            approval = await workflow.wait_for_signal("approve", timeout=timedelta(hours=1))
        except TimeoutError:
            return await workflow.execute_activity("escalate", draft)
        return await workflow.execute_activity("publish", approval)


def draft_done() -> History:
    return History().start("topic").completed().activity(1, "draft").done(1, "d").task()


def test_reaching_the_wait_with_no_signal_starts_the_timeout_timer():
    assert replay(Approval, draft_done()) == ["start timer 2 3600s"]


def test_signal_buffered_before_the_wait_resolves_it_without_a_timer_but_still_uses_its_seq():
    h = History().start("topic").completed().activity(1, "draft").signal("approve", {"by": "dana"}).done(1, "d").task()

    assert replay(Approval, h) == ['activity 3 publish {"by":"dana"}']


def test_signal_that_arrives_while_the_timer_is_pending_wins_and_cancels_the_timer():
    h = draft_done().completed().timer(2).signal("approve", "yes").task()

    assert replay(Approval, h) == ["cancel timer 2", 'activity 3 publish "yes"']


def test_timer_that_fires_first_means_timeout_even_if_the_signal_arrives_later():
    h = draft_done().completed().timer(2).fired(2).signal("approve", "too late").task()

    assert replay(Approval, h) == ['activity 3 escalate "d"']


def test_signal_recorded_while_the_waiting_task_was_in_flight_still_wins():
    h = (History().start("topic").completed().activity(1, "draft").done(1, "d")
         .task().signal("approve", "yes").completed().timer(2)
         .task())

    assert replay(Approval, h) == ["cancel timer 2", 'activity 3 publish "yes"']


def test_cancel_dropped_by_the_engine_because_the_timer_fired_meanwhile_is_tolerated():
    h = (draft_done().completed().timer(2).signal("approve", "yes")
         .task().fired(2).completed().activity(3, "publish")
         .done(3, "published").task())

    assert replay(Approval, h) == ['complete "published"']


def test_successive_waits_consume_signals_in_history_order_and_ignore_other_names():
    @workflow.defn
    class TwoVotes:
        async def run(self, _):
            return [await workflow.wait_for_signal("vote"), await workflow.wait_for_signal("vote")]

    h = History().begin().signal("vote", 1).signal("cancel", "x").signal("vote", 2).task()

    assert replay(TwoVotes, h) == ["complete [1,2]"]


def test_wait_without_timeout_blocks_with_no_command_and_uses_no_seq():
    @workflow.defn
    class Gate:
        async def run(self, _):
            await workflow.wait_for_signal("go")
            return await workflow.execute_activity("work")

    h = History().start()
    assert replay(Gate, h) == []

    h.completed().signal("go").task()
    assert replay(Gate, h) == ["activity 1 work"]


# ---------- determinism ----------

def test_different_activity_at_a_recorded_seq_is_non_deterministic():
    @workflow.defn
    class OrderV2:
        async def run(self, order):
            await workflow.execute_activity("refund", order)  # history recorded "charge" here

    h = History().start({"id": 7}).completed().activity(1, "charge").done(1, "r").task()

    failure = task_failure(OrderV2, h)
    assert failure.type == "NonDeterminismError"
    assert "activity 1 charge" in failure.message and "activity 1 refund" in failure.message


def test_code_that_no_longer_reaches_a_recorded_step_is_non_deterministic():
    @workflow.defn
    class OrderV2:
        async def run(self, order):
            return "done early"

    h = History().start({"id": 7}).completed().activity(1, "charge").done(1, "r").task()

    assert "activity 1 charge" in task_failure(OrderV2, h).message


def test_timer_where_history_recorded_an_activity_is_non_deterministic():
    @workflow.defn
    class OrderV2:
        async def run(self, order):
            await workflow.sleep(60)

    h = History().start({"id": 7}).completed().activity(1, "charge").done(1, "r").task()

    assert "start timer 1" in task_failure(OrderV2, h).message


def test_failed_workflow_tasks_are_not_replay_rounds():
    # The second task failed (e.g. a bug fixed since); its events still reach the next round.
    h = (History().start({"id": 7}).completed().activity(1, "charge").done(1, "r-1")
         .task().task_failed().task())

    assert replay(Order, h) == ['activity 2 ship "r-1"']


def test_awaiting_asyncio_inside_a_workflow_fails_the_task_instead_of_running_nondeterministically():
    @workflow.defn
    class UsesAsyncio:
        async def run(self, _):
            await asyncio.sleep(1)

    failure = task_failure(UsesAsyncio, History().start())
    assert failure.type == "WorkflowUsageError"
    assert "workflow.sleep" in failure.message


def test_signal_after_a_timeout_is_kept_for_the_next_wait_not_swallowed_by_the_expired_one():
    @workflow.defn
    class AskTwice:
        async def run(self, _):
            try:
                return await workflow.wait_for_signal("approve", timeout=60)
            except TimeoutError:
                return {"second try": await workflow.wait_for_signal("approve")}

    h = History().start().completed().timer(1, "PT1M").fired(1).signal("approve", "late").task()

    assert replay(AskTwice, h) == ['complete {"second try":"late"}']
