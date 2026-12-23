from ticketing.application.models import OrderView, SeatView
from ticketing.application.ports.admission import LockService, WaitingRoom
from ticketing.application.ports.read_models import OrderStatusStore, SeatMapStore
from ticketing.domain.events import OrderStatusChanged, SeatStateChanged


class ProjectOrderStatus:
    """Update the status that the API shows and let the next user try the seat."""

    def __init__(
        self, statuses: OrderStatusStore, waiting_room: WaitingRoom, locks: LockService
    ) -> None:
        self._statuses = statuses
        self._waiting_room = waiting_room
        self._locks = locks

    async def __call__(self, event: OrderStatusChanged) -> None:
        await self._statuses.put(
            OrderView(
                order_id=event.order_id,
                user_id=event.user_id,
                event_id=event.event_id,
                seat_id=event.seat_id,
                status=event.status,
                reason=event.reason,
                expires_at=event.expires_at,
                updated_at=event.occurred_at,
                version=event.version,
            )
        )
        await self._waiting_room.leave(event.event_id, event.order_id)
        await self._locks.release_seat(event.seat_id, event.order_id)


class ProjectSeatState:
    def __init__(self, seat_map: SeatMapStore) -> None:
        self._seat_map = seat_map

    async def __call__(self, event: SeatStateChanged) -> None:
        await self._seat_map.put(
            SeatView(
                seat_id=event.seat_id,
                event_id=event.event_id,
                label=event.label,
                price_cents=event.price_cents,
                status=event.status,
                version=event.version,
            )
        )
