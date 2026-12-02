from fraud_feast.repo import definitions
from fraud_feast.runtime import store


def sync(feature_store):
    wanted = definitions()
    names = {(type(item).__name__, item.name) for item in wanted}
    registered = [
        *feature_store.list_feature_services(),
        *feature_store.list_feature_views(),
        *feature_store.list_on_demand_feature_views(),
        *feature_store.list_entities(),
        *feature_store.list_data_sources(),
    ]
    stale = [item for item in registered if (type(item).__name__, item.name) not in names]
    feature_store.apply(wanted, objects_to_delete=stale, partial=False)


def main():
    sync(store())


if __name__ == "__main__":
    main()
