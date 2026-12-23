import numpy as np
from storage_type import RowStore, ColumnStore

class StorageManager:
    def __init__(self, buffer_pool):
        self.buffer_pool = buffer_pool
        self.tables = {}

    def register_table(self, table_name, store, column_names):
        self.tables[table_name] = {
            "store": store,
            "columns": column_names
        }

    def get_table(self, table_name):
        if table_name not in self.tables:
            raise ValueError(f"Table {table_name} not found in storage.")

        table_info = self.tables[table_name]
        store = table_info["store"]
        cols = table_info["columns"]

        if isinstance(store, RowStore):
            all_rows = list(store.scan())
            
            data_dict = {}
            for i, col_name in enumerate(cols):
                data_dict[col_name] = np.array([row[i] for row in all_rows])
            return data_dict

        elif isinstance(store, ColumnStore):
            data_dict = {}
            for col_name in cols:
                data_dict[col_name] = np.array(list(store.scan_column(col_name)))
            return data_dict
        
        else:
            raise TypeError("Unsupported store type. Must be RowStore or ColumnStore.")

    def get_all_table_names(self):
        return list(self.tables.keys())