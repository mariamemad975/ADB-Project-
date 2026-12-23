class Query:
    def __init__(self, table_name):
        self.table_name = table_name
        self.filters = []      # List of (column, value)
        self.projections = []  # Columns to keep
        self.join_info = None  # (other_table, left_on, right_on)

    def where(self, column, value):
        self.filters.append((column, value))
        return self

    def select(self, *columns):
        self.projections = list(columns)
        return self

    def join(self, other_table, left_on, right_on):
        self.join_info = (other_table, left_on, right_on)
        return self