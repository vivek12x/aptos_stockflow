"""Provider client. A timeout or dropped connection is UNKNOWN, never success or failure."""
import os

import httpx

PAYMENT_URL = os.environ.get("PAYMENT_URL", "http://localhost:9000")
TIMEOUT = float(os.environ.get("PAYMENT_TIMEOUT", "2"))


class PaymentUnknown(Exception):
    pass


class ProviderDown(Exception):
    pass


class HttpProvider:
    def __init__(self, url=PAYMENT_URL, transport=None):
        self.http = httpx.AsyncClient(base_url=url, timeout=TIMEOUT, transport=transport)

    async def charge(self, order_id, amount_minor):
        """-> 'CHARGED' | 'DECLINED'; raises PaymentUnknown."""
        try:
            r = await self.http.post("/charge", json={"order_id": order_id, "amount_minor": amount_minor})
            status = r.json()["status"]
        except (httpx.HTTPError, ValueError, KeyError) as e:
            raise PaymentUnknown() from e
        if status not in ("CHARGED", "DECLINED"):
            raise PaymentUnknown()
        return status

    async def status(self, order_id):
        """-> 'CHARGED' | 'NOT_CHARGED'; raises ProviderDown."""
        try:
            r = await self.http.get(f"/charges/{order_id}")
        except httpx.HTTPError as e:
            raise ProviderDown() from e
        if r.status_code == 404:
            return "NOT_CHARGED"
        if r.status_code != 200:
            raise ProviderDown()
        return "CHARGED" if r.json()["status"] in ("CHARGED", "REFUNDED") else "NOT_CHARGED"

    async def refund(self, order_id):
        try:
            r = await self.http.post(f"/refunds/{order_id}")
        except httpx.HTTPError as e:
            raise ProviderDown() from e
        if r.status_code not in (200, 404):
            raise ProviderDown()
