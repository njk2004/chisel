class QueryRouter:
    def __init__(self, metadata_layer):
        self.metadata = metadata_layer

    def route_query(self, filter_column: str, raw_data_path: str):
        layouts = self.metadata.get_all_layouts()
        for path, info in layouts.items():
            if info.get("sort_key") == filter_column:
                return path
        return raw_data_path
