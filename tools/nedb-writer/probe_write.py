"""Probe: write one sale through the Django ORM (embedded NEDB),
mirroring import_transactions_csv._import_transaction, then print ids."""
from datetime import datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

from checkout.models import Payment, Sale, SaleItem
from saloncore.models import Salon

salon = Salon.objects.create(name="Probe Salon", timezone="America/New_York")
print("SALON_ID", salon.pk)

when = datetime(2023, 1, 28, 17, 17, 1, tzinfo=ZoneInfo("America/New_York"))
sale = Sale.objects.create(
    salon=salon, client=None, status=Sale.Status.COMPLETED, completed_at=when
)
Sale.objects.filter(pk=sale.pk).update(created_at=when)
print("SALE_ID", sale.pk)

item = SaleItem(
    sale=sale,
    kind=SaleItem.Kind.SERVICE,
    description="Ladies Haircut",
    quantity=1,
    unit_price=Decimal("70.00"),
    discount_amount=Decimal("5.00"),
)
item.save()
print("ITEM_ID", item.pk)

pay = Payment.objects.create(
    sale=sale,
    method=Payment.Method.EXTERNAL,
    amount=Decimal("65.00"),
    status=Payment.Status.COMPLETED,
    provider_reference="k9Qfax5gJbdbiFW8DXI2bg",
)
print("PAYMENT_ID", pay.pk)
print("PROBE_WRITE_OK")
