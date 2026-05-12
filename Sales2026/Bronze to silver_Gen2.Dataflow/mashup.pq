[DefaultOutputDestinationSettings = [DestinationDefinition = [Kind = "Reference", QueryName = "DefaultDestination", IsNewTarget = true], UpdateMethod = [Kind = "Replace"], DestinationTypeSettings = [Kind = "Table"]], StagingDefinition = [Kind = "FastCopy"]]
section Section1;
[DataDestinations = {[Definition = [Kind = "Reference", QueryName = "emp_sales_DataDestination", IsNewTarget = true], Settings = [Kind = "Automatic", TypeSettings = [Kind = "Table"]]]}]
shared emp_sales = let
  Source = Lakehouse.Contents(null),
  Navigation = Source{[workspaceId = "e86ee210-25e1-4958-a923-444c15ba95ad"]}[Data],
  #"Navigation 1" = Navigation{[lakehouseId = "9df66148-a2ec-40c3-a43e-a8f6b135d283"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[Id = "emp_sales", ItemKind = "Table"]}[Data],
  #"Removed columns" = Table.RemoveColumns(#"Navigation 2", {"HIREDATE", "SAL", "COMM", "DEPTNO"}),
  #"Choose columns" = Table.SelectColumns(#"Removed columns", {"MGR", "TransDate", "Account", "Customer", "Department", "Amount"}),
  #"Removed top rows" = Table.Skip(#"Choose columns", 2),
  #"Removed bottom rows" = Table.RemoveLastN(#"Removed top rows", 10),
  #"Removed duplicates" = Table.Distinct(#"Removed bottom rows", {"Customer"}),
  #"Removed blank rows" = Table.SelectRows(#"Removed duplicates", each not List.IsEmpty(List.RemoveMatchingItems(Record.FieldValues(_), {"", null}))),
  #"Changed column type" = Table.TransformColumnTypes(#"Removed blank rows", {{"Amount", Int64.Type}}),
  #"Split column by delimiter" = Table.SplitColumn(#"Changed column type", "Customer", Splitter.SplitTextByDelimiter(" "), {"Customer.1", "Customer.2"}),
  #"Changed column type 1" = Table.TransformColumnTypes(#"Split column by delimiter", {{"TransDate", type date}}),
  #"Inserted year" = Table.AddColumn(#"Changed column type 1", "Year", each Date.Year([TransDate]), type nullable number),
  #"Inserted month name" = Table.AddColumn(#"Inserted year", "Month name", each Date.MonthName([TransDate]), type nullable text),
  #"Inserted month" = Table.AddColumn(#"Inserted month name", "Month", each Date.Month([TransDate]), type nullable number),
  #"Added rank column" = Table.AddRankColumn(#"Inserted month", "Rank", {{"Account", Order.Descending}}),
  #"Added index" = Table.AddIndexColumn(#"Added rank column", "Index", 0, 1, Int64.Type),
  #"Added index 1" = Table.AddIndexColumn(#"Added index", "Index (2)", 1, 1, Int64.Type),
  #"Inserted uppercased text" = Table.AddColumn(#"Added index 1", "UPPERCASE", each Text.Upper([Customer.2]), type nullable text)
in
  #"Inserted uppercased text";
[BindToDefaultDestination = true]
shared publicholiday = let
  Source = Lakehouse.Contents(null),
  Navigation = Source{[workspaceId = "e86ee210-25e1-4958-a923-444c15ba95ad"]}[Data],
  #"Navigation 1" = Navigation{[lakehouseId = "9df66148-a2ec-40c3-a43e-a8f6b135d283"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[Id = "publicholiday", ItemKind = "Table"]}[Data],
  #"Promoted headers" = Table.PromoteHeaders(#"Navigation 2", [PromoteAllScalars = true]),
  #"Changed column type" = Table.TransformColumnTypes(#"Promoted headers", {{"443", Int64.Type}}),
  #"Replaced value" = Table.ReplaceValue(#"Changed column type", "AE", "Test", Replacer.ReplaceText, {"AC"}),
  #"Marked key columns" = Table.AddKey(#"Replaced value", {"AC"}, false)
in
  #"Marked key columns";
shared emp_sales_DataDestination = let
  Pattern = Lakehouse.Contents([CreateNavigationProperties = false, EnableFolding = false, HierarchicalNavigation = null, EnableVorder = true, OutputMetadataRefresh = true]),
  Navigation_1 = Pattern{[workspaceId = "e86ee210-25e1-4958-a923-444c15ba95ad"]}[Data],
  Navigation_2 = Navigation_1{[lakehouseId = "3b97bd1a-aaba-4801-af82-9c4d642515b8"]}[Data],
  TableNavigation = Navigation_2{[Id = "emp_sales", ItemKind = "Table"]}?[Data]?
in
  TableNavigation;
[BindToDefaultDestination = true]
shared #"emp_sales (2)" = let
  Source = Lakehouse.Contents(null),
  Navigation = Source{[workspaceId = "e86ee210-25e1-4958-a923-444c15ba95ad"]}[Data],
  #"Navigation 1" = Navigation{[lakehouseId = "9df66148-a2ec-40c3-a43e-a8f6b135d283"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[Id = "emp_sales", ItemKind = "Table"]}[Data],
  #"Removed columns" = Table.RemoveColumns(#"Navigation 2", {"HIREDATE", "SAL", "COMM", "DEPTNO"}),
  #"Choose columns" = Table.SelectColumns(#"Removed columns", {"MGR", "TransDate", "Account", "Customer", "Department", "Amount"}),
  #"Removed top rows" = Table.Skip(#"Choose columns", 2),
  #"Removed bottom rows" = Table.RemoveLastN(#"Removed top rows", 10),
  #"Removed duplicates" = Table.Distinct(#"Removed bottom rows", {"Customer"}),
  #"Removed blank rows" = Table.SelectRows(#"Removed duplicates", each not List.IsEmpty(List.RemoveMatchingItems(Record.FieldValues(_), {"", null}))),
  #"Changed column type" = Table.TransformColumnTypes(#"Removed blank rows", {{"Amount", Int64.Type}})
in
  #"Changed column type";
[BindToDefaultDestination = true]
shared #"emp_sales (3)" = let
  Source = emp_sales
in
  Source;
[BindToDefaultDestination = true]
shared Append = let
  Source = Table.Combine({#"emp_sales (2)", #"emp_sales (3)"}),
  #"Changed column type" = Table.TransformColumnTypes(Source, {{"Customer.1", type text}, {"Customer.2", type text}})
in
  #"Changed column type";
[BindToDefaultDestination = true]
shared #"Left join" = let
  Source = Table.NestedJoin(#"emp_sales (2)", {"Department"}, #"emp_sales (3)", {"Customer.2"}, "emp_sales (3)", JoinKind.LeftOuter),
  #"Expanded emp_sales (3)" = Table.ExpandTableColumn(Source, "emp_sales (3)", {"Account", "Customer.1", "Customer.2"}, {"emp_sales (3).Account", "emp_sales (3).Customer.1", "emp_sales (3).Customer.2"})
in
  #"Expanded emp_sales (3)";
shared DefaultDestination = let
  Source = Lakehouse.Contents([CreateNavigationProperties = false, EnableFolding = false, HierarchicalNavigation = null, EnableVorder = true, OutputMetadataRefresh = true]),
  #"Navigation 1" = Source{[workspaceId = "e86ee210-25e1-4958-a923-444c15ba95ad"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[lakehouseId = "3b97bd1a-aaba-4801-af82-9c4d642515b8"]}[Data]
in
  #"Navigation 2";
