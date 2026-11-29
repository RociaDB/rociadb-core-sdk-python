"""TenantService methods."""

from __future__ import annotations

import logging
from typing import Optional

from rociadb_sdk._core import _ClientCore
from rociadb_sdk._pagination import DEFAULT_PAGE_SIZE, _optional_cursor, _page_request
from rociadb_sdk._pb.upstream.v1 import upstream_pb2 as pb
from rociadb_sdk.types import Page

_logger = logging.getLogger("rociadb_sdk")


class _TenantMixin(_ClientCore):
    async def list_tenants(
        self, limit: Optional[int] = None, cursor: Optional[str] = None
    ) -> Page[str]:
        """List the tenant ids known to the deployment. Not scoped to a tenant, and not
        access-controlled: any authenticated data-plane token can call it."""
        _logger.debug(
            "listing tenants limit=%s cursor=%r", limit or DEFAULT_PAGE_SIZE, cursor or ""
        )
        response = await self._unary(
            "failed to list tenants",
            self._tenants.ListTenants,
            pb.ListTenantsRequest(page=_page_request(limit, cursor)),
        )
        return Page(
            items=list(response.tenant_ids), next_cursor=_optional_cursor(response.page.next_cursor)
        )
