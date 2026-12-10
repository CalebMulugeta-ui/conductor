from conductor import ActivityError, Saga, workflow
from conductor._replay import run_workflow_task

from history import History, describe


@workflow.defn
class Order:
    async def run(self, order):
        saga = Saga()
        try:
            reservation = await workflow.execute_activity("reserve", order)
            saga.add_compensation("release", reservation)
            payment = await workflow.execute_activity("charge", order)
            saga.add_compensation("refund", payment)
            return await workflow.execute_activity("ship", order)
        except ActivityError:
            await saga.compensate()
            raise


def replay(h: History) -> list[str]:
    result = run_workflow_task(Order, "wf-1", h.events)
    assert result.failure is None, result.failure
    return [describe(c) for c in result.commands]


def shipped_failed() -> History:
    return (History().start(1).completed().activity(1, "reserve").done(1, "res-1")
            .task().completed().activity(2, "charge").done(2, "pay-1")
            .task().completed().activity(3, "ship").act_failed(3, "OutOfStock", "empty").task())


def test_failed_step_runs_compensations_newest_first_one_task_at_a_time():
    h = shipped_failed()
    assert replay(h) == ['activity 4 refund "pay-1"']

    h.completed().activity(4, "refund").done(4, "refunded").task()
    assert replay(h) == ['activity 5 release "res-1"']

    h.completed().activity(5, "release").done(5, "released").task()
    assert replay(h) == ["fail ActivityError: OutOfStock: empty"]  # the original error, after cleanup


def test_a_compensation_that_fails_for_good_does_not_stop_the_others():
    h = shipped_failed().completed().activity(4, "refund").act_failed(4, "RefundRejected", "card closed").task()
    assert replay(h) == ['activity 5 release "res-1"']

    h.completed().activity(5, "release").done(5, "released").task()
    [command] = replay(h)
    assert command.startswith("fail CompensationError: compensation failed: refund (RefundRejected: card closed)")
