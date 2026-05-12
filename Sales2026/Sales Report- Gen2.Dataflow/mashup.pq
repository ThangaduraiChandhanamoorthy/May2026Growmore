[DefaultOutputDestinationSettings = [DestinationDefinition = [Kind = "Reference", QueryName = "DefaultDestination", IsNewTarget = true], UpdateMethod = [Kind = "Replace"], DestinationTypeSettings = [Kind = "Table"]], StagingDefinition = [Kind = "FastCopy"]]
section Section1;
[DataDestinations = {[Definition = [Kind = "Reference", QueryName = "dep_clone_DataDestination", IsNewTarget = true], Settings = [Kind = "Automatic", TypeSettings = [Kind = "Table"]]]}]
shared dep_clone = let
  Source = Lakehouse.Contents(null),
  Navigation = Source{[workspaceId = "e86ee210-25e1-4958-a923-444c15ba95ad"]}[Data],
  #"Navigation 1" = Navigation{[lakehouseId = "9df66148-a2ec-40c3-a43e-a8f6b135d283"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[Id = "dep_clone", ItemKind = "Table"]}[Data]
in
  #"Navigation 2";
[DataDestinations = {[Definition = [Kind = "Reference", QueryName = "emp_salary_DataDestination", IsNewTarget = true], Settings = [Kind = "Automatic", TypeSettings = [Kind = "Table"]]]}]
shared emp_salary = let
  Source = Lakehouse.Contents(null),
  Navigation = Source{[workspaceId = "e86ee210-25e1-4958-a923-444c15ba95ad"]}[Data],
  #"Navigation 1" = Navigation{[lakehouseId = "9df66148-a2ec-40c3-a43e-a8f6b135d283"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[Id = "emp_salary", ItemKind = "Table"]}[Data],
  #"Removed columns" = Table.RemoveColumns(#"Navigation 2", {"MGR"})
in
  #"Removed columns";
[DataDestinations = {[Definition = [Kind = "Reference", QueryName = "publicholiday_DataDestination", IsNewTarget = true], Settings = [Kind = "Automatic", TypeSettings = [Kind = "Table"]]]}]
shared publicholiday = let
  Source = Lakehouse.Contents(null),
  Navigation = Source{[workspaceId = "e86ee210-25e1-4958-a923-444c15ba95ad"]}[Data],
  #"Navigation 1" = Navigation{[lakehouseId = "9df66148-a2ec-40c3-a43e-a8f6b135d283"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[Id = "publicholiday", ItemKind = "Table"]}[Data]
in
  #"Navigation 2";
shared Employee = let
  Source = Table.FromRows(Json.Document(Binary.Decompress(Binary.FromText("i45WMlTSUQpKzAWSSrE60UpGQIZTYk5iViZYJBYA", BinaryEncoding.Base64), Compression.Deflate)), let _t = ((type nullable text) meta [Serialized.Text = true]) in type table [Empid = _t, Ename = _t, Column1 = _t]),
  #"Changed column type" = Table.TransformColumnTypes(Source, {{"Empid", Int64.Type}, {"Ename", type text}})
in
  #"Changed column type";
shared DefaultDestination = let
  Source = Lakehouse.Contents([CreateNavigationProperties = false, EnableFolding = false, HierarchicalNavigation = null, EnableVorder = true, OutputMetadataRefresh = true]),
  #"Navigation 1" = Source{[workspaceId = "e86ee210-25e1-4958-a923-444c15ba95ad"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[lakehouseId = "3b97bd1a-aaba-4801-af82-9c4d642515b8"]}[Data]
in
  #"Navigation 2";
shared emp_salary_DataDestination = let
  Pattern = Lakehouse.Contents([CreateNavigationProperties = false, EnableFolding = false]),
  Navigation_1 = Pattern{[workspaceId = "e86ee210-25e1-4958-a923-444c15ba95ad"]}[Data],
  Navigation_2 = Navigation_1{[lakehouseId = "3b97bd1a-aaba-4801-af82-9c4d642515b8"]}[Data],
  TableNavigation = Navigation_2{[Id = "emp_salary", ItemKind = "Table"]}?[Data]?
in
  TableNavigation;
shared dep_clone_DataDestination = let
  Pattern = Lakehouse.Contents([CreateNavigationProperties = false, EnableFolding = false]),
  Navigation_1 = Pattern{[workspaceId = "e86ee210-25e1-4958-a923-444c15ba95ad"]}[Data],
  Navigation_2 = Navigation_1{[lakehouseId = "3b97bd1a-aaba-4801-af82-9c4d642515b8"]}[Data],
  TableNavigation = Navigation_2{[Id = "dep_clone", ItemKind = "Table"]}?[Data]?
in
  TableNavigation;
shared publicholiday_DataDestination = let
  Pattern = Lakehouse.Contents([CreateNavigationProperties = false, EnableFolding = false]),
  Navigation_1 = Pattern{[workspaceId = "e86ee210-25e1-4958-a923-444c15ba95ad"]}[Data],
  Navigation_2 = Navigation_1{[lakehouseId = "3b97bd1a-aaba-4801-af82-9c4d642515b8"]}[Data],
  TableNavigation = Navigation_2{[Id = "publicholiday", ItemKind = "Table"]}?[Data]?
in
  TableNavigation;
