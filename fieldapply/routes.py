"""Independent registry, ownership, and publication command surfaces."""

from . import apply, objects, publication, registry, transfers

COMMANDS = {
    "contract-create": registry.create_contract,
    "view-add": registry.add_view,
    "contract-seal": registry.seal,
    "object-register": objects.register,
    "apply": apply.apply,
    "transfer-prepare": transfers.prepare,
    "transfer-approve": transfers.approve,
    "transfer-revoke": transfers.revoke,
    "channel-open": publication.open_channel,
    "publish": publication.publish,
    "subscribe": publication.subscribe,
    "pair-subscribe": publication.pair_subscribe,
    "consume": publication.consume,
    "pair-consume": publication.pair_consume,
}
PROJECTIONS = (
    "schema_contracts", "schema_views", "schema_bindings", "objects", "field_values", "field_claims",
    "apply_attempts", "transfer_plans", "transfer_authorizations", "publication_channels", "releases",
    "release_pairings", "pairing_ranges", "subscriptions", "pair_subscriptions", "deliveries", "pair_skips",
)
