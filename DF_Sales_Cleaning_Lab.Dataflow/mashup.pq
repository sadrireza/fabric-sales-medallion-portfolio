[StagingDefinition = [Kind = "FastCopy"]]
section Section1;
[DataDestinations = {[Definition = [Kind = "Reference", QueryName = "Sales_Cleaned_PQ_DataDestination", IsNewTarget = true], Settings = [Kind = "Manual", AllowCreation = true, ColumnSettings = [Mappings = {[SourceColumnName = "OrderID", DestinationColumnName = "OrderID"], [SourceColumnName = "CustomerName", DestinationColumnName = "CustomerName"], [SourceColumnName = "OrderDate", DestinationColumnName = "OrderDate"], [SourceColumnName = "Amount", DestinationColumnName = "Amount"]}], DynamicSchema = true, UpdateMethod = [Kind = "Replace"], TypeSettings = [Kind = "Table"]]]}]
shared Sales_Cleaned_PQ = let
  Source = Lakehouse.Contents(null),
  Navigation = Source{[workspaceId = "13959a49-3d29-4e3b-b65e-6e6b39a9b411"]}[Data],
  #"Navigation 1" = Navigation{[lakehouseId = "b4aed6c5-d877-42cc-a4fe-5ad6407e3510"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[Id = "lab_bronze_sales", ItemKind = "Table"]}[Data],
  #"Trimmed text" = Table.TransformColumns(#"Navigation 2", {{"CustomerName", each Text.Trim(_), type nullable text}}),
  #"Filtered rows" = Table.SelectRows(#"Trimmed text", each [Amount] > 0),
  #"Removed duplicates" = Table.Distinct(#"Filtered rows", {"OrderID"})
in
  #"Removed duplicates";
shared Sales_Cleaned_PQ_DataDestination = let
  Pattern = Lakehouse.Contents([HierarchicalNavigation = true, EnableVorder = true, OutputMetadataRefresh = true, CreateNavigationProperties = false, EnableFolding = false]),
  Navigation_1 = Pattern{[workspaceId = "13959a49-3d29-4e3b-b65e-6e6b39a9b411"]}[Data],
  Navigation_2 = Navigation_1{[lakehouseId = "b4aed6c5-d877-42cc-a4fe-5ad6407e3510"]}[Data],
  Navigation_3 = Navigation_2{[Id = "dbo", ItemKind = "Schema"]}[Data],
  TableNavigation = Navigation_3{[Id = "lab_silver_sales_dataflow", ItemKind = "Table"]}?[Data]?
in
  TableNavigation;
