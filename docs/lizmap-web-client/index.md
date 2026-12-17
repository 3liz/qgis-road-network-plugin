# Lizmap Web Client tools

The road network can be published with [Lizmap Web Client](https://docs.lizmap.com/) (LWC).
The Lizmap module [lizmap-roadnetwork-module](https://github.com/3liz/lizmap-roadnetwork-module)
adds tools to the web map so that users can work with **linear references**
(road, marker, abscissa, offset and side) directly in the browser.

The module runs its own queries, with the `road_graph` functions of the plugin: no Lizmap action
and no other database function are needed.

!!! note
    This page describes the version 0.2 of the module. To upgrade from a version 0.1, see [Upgrade the module](#upgrade-the-module).

    The user interface is displayed in the language of Lizmap: English or French, see [Translations](#translations).
    This page gives the labels of the French interface, with the English text.

## Features

The module adds four tools:

| Tool | Where |
|------|-------|
| [Road network panel](#road-network-panel) | Mini-dock *Graphe routier* |
| [Create a geometry from references](#create-a-geometry-from-references) | Editing form |
| [Split a line](#split-a-line-at-a-point) | Feature popup |
| [Merge two lines](#merge-two-lines) | Feature popup |

### Road network panel

The module adds a mini-dock named **Graphe routier** (*Road network*).
It opens when the map loads.

![Road network panel, with the references of the clicked point](../media/lizmap/lizmap_dock_panel.jpg)

The panel contains a form with these fields:

| Label | Meaning |
|-------|---------|
| Route | Road code, for example `D1`. The list of values comes from the `roads` layer. |
| PR | Marker code (in French: *point de repère*) |
| Abscisse | Abscissa: distance in meters from the marker |
| Cumul | Cumulative distance in meters from the start of the road (read-only) |
| Décalage | Offset: distance in meters from the road axis |
| Côté | Side of the road: *Gauche* (left) or *Droite* (right) |

#### Get the references of a point

When the panel is open, **click on the map**. The references of the clicked point
fill the form, and the point is displayed on the map.

#### Show the references when hovering the map

Check **Activer le calcul au survol** (*Enable calculation on hover*).
When the mouse moves over the map, a tooltip displays the references
of the point under the cursor, for example `D1 - PR 3 + 250m (2m G)`.
The values in the form are updated too.

![References of the point under the cursor](../media/lizmap/lizmap_dock_hover.jpg)

To limit the number of requests to the server:

* the module sends at most one request every 200 ms,
* no request is sent while the user drags the map.

This option is not available while the editing form is open.

#### Center the map on references

Type a road, a marker, an abscissa, an offset and a side in the form,
then click **Centrer** (*Center*). The map zooms on the corresponding point, at the scale
closest to 1:2,500 (project variable `road_network_zoom_scale`).

!!! tip
    Click and hover only work at scale 1:50,000 or larger (project variable `road_network_min_scale`).
    At a smaller scale, a message asks the user to zoom in.

### Create a geometry from references

When the user opens the Lizmap editing form for a **point** or **line** layer,
the module adds a collapsible section above the form:
**Create the geometry from references**.

![Create the geometry of a line from references](../media/lizmap/lizmap_editing_geometry_from_references.jpg)

The fields depend on the geometry type of the layer:

* **Point layer**: road, marker, abscissa, offset and side.
* **Line layer**: road, start marker and abscissa (*PR début*, *Abscisse début*),
  end marker and abscissa (*PR fin*, *Abscisse fin*), offset and side.

#### References of the edited feature

When an **existing feature** is edited, the fields are filled with its references,
so that a geometry created again keeps the road and the offset of the data:

* the **road**, the **offset** and the **side** come from the fields `road_code`, `offset` and `side`
  of the editing form, if they exist and are not empty,
* otherwise, they are read from the geometry of the feature: at the point, or at the **middle of the line**.
  The start of a line is often on an intersection, unlike its middle,
* the **markers** and **abscissas** are always read from the geometry: at the point,
  or at the start and end of the line, on the road of the feature, in the direction of the road.

These values are only set when the form is opened, and again with the button **Reset**:
the values changed by the user, or read from a modified geometry, are not replaced.

![References of an edited point](../media/lizmap/lizmap_editing_point.jpg)

#### Road code of the editing form

When the user chooses another road in the **Route** field, or creates the geometry,
the road is copied into the field `road_code` of the editing form, if it exists.
It is saved with the feature only if this field is **editable**, or **hidden** with the widget *Hidden* of QGIS.
Lizmap does not save a read-only field: a field not editable in QGIS, or a field missing
in the drag and drop form.

!!! tip
    To save the road chosen by the user without displaying the field, use the widget *Hidden*
    for the field `road_code` in the QGIS project. With a read-only field, the database
    replaces the road code by the closest road only when the geometry
    [moves away from its road](../user-guide/managed-objects.md#automatic-calculation-of-the-references).

#### Buttons

| Button | Action |
|--------|--------|
| **Create** | Computes the geometry from the references and replaces the geometry of the edited feature. If the start references are after the end references, the module swaps them. |
| **Reset** | Deletes the drawn geometry, and sets again the references of the edited feature and its road code. |
| **Edge**, start row | Sets the start references to the start of the edge located at the start references. |
| **Road**, start row | Sets the start references to the start of the road. |
| **Edge**, end row | Sets the end references to the end of the edge located at the end references. |
| **Road**, end row | Sets the end references to the end of the road. |

The **Tronçon** and **Route** buttons are only available for line layers.
After that, the line geometry is computed again.

#### Snap a drawn geometry to the road

When the user draws or modifies the geometry with the Lizmap drawing tools,
the module:

1. reads the references of the point, or of the first and last vertices of the line,
2. fills the reference fields with these values,
3. replaces the drawn geometry with the geometry computed from these references.

As a result, the geometry always follows the road. If the road field has a value,
only this road is used to find the references.

If no reference is found, a message tells the user that the
geometry could not be created. The most common cause is a point more than
50 m away from the road.

When the feature is saved, the **Graphe routier** panel opens again.

### Split a line at a point

This tool adds a button to the popup of the features of a line layer.
It splits a line in two features at a point.

The tool is available for the line layers of the [managed objects](../user-guide/managed-objects.md):
their table must be in the managed objects layer.
The button is only displayed if the user can **modify the geometry** and
**create features** in this layer, in the Lizmap editing configuration.
These rights can be changed with the project variable `road_network_split_rights`
(see [Configure the module](#3-configure-the-module)).

1. Open the **Graphe routier** panel and click on the line where it must be split.
   A red point is displayed on the map.
2. In the popup of the line, click **Split the line at the red point**.
3. Confirm the operation.

The database function `road_graph.split_table_linestring_feature_by_point`
splits the line, and the layer is refreshed.

The two lines follow the **direction of the road**, even if the line was drawn
in the opposite direction: the original feature keeps the first part,
and the new feature gets the second part. Their start and end references
are calculated in the direction of the road.

### Merge two lines

This tool adds a button to the popup of the features of a line layer.
It merges two features of the same layer into one feature.

Like the split, the tool is available for the line layers of the managed objects.
The button is only displayed if the user can **modify the geometry** and
**create features** in this layer, in the Lizmap editing configuration.
The right to delete features is not required by default, even if the second feature is deleted.
These rights can be changed with the project variable `road_network_merge_rights`
(see [Configure the module](#3-configure-the-module)).

1. In the popup of the first line, click **Choose this feature to merge**. The button label becomes
   **Feature chosen to merge**.
   To cancel, click this button again.
2. Click on the second line on the map. In its popup, click
   **Merge with the chosen feature**.
3. Confirm the operation.

The database function `road_graph.merge_table_linestring_features` merges them
and the layer is refreshed. The popup then shows only the merged feature.

The merged feature is the **feature chosen first**: it keeps its field values,
and the second feature is deleted. Its references are calculated from the merged line,
in the direction of the road.

Once a first feature is chosen, the merge button is only displayed for features
of the same layer.

!!! note
    The server checks the rights again before a split or a merge. The lines excluded
    by the filters of the layer for the user, by login or by polygon, cannot be split or merged.

## Installation

### 1. Install the module

Install the module [lizmap-roadnetwork-module](https://github.com/3liz/lizmap-roadnetwork-module)
in Lizmap Web Client 3.9 or 3.10, as explained in its README, for example with Composer
in the folder `lizmap/my-packages`:

```bash
cp -n lizmap/my-packages/composer.json.dist lizmap/my-packages/composer.json
composer require --working-dir=lizmap/my-packages "lizmap/lizmap-roadnetwork-module"
```

Then **activate** the module and run the installer, from the folder of Lizmap Web Client:

```bash
php lizmap/install/configurator.php roadnetwork
php lizmap/install/installer.php
./lizmap/install/clean_vartmp.sh
./lizmap/install/set_rights.sh
```

!!! warning
    Without the command `configurator.php`, the module is not activated: the tools are not displayed,
    without any message.

The installation creates the group of users **Road network Lizmap**, with the right
**Use the road network tools in the map**. In the Lizmap administration, add the users to this group,
or give this right to other groups: the tools are only loaded for the users with this right.

#### Upgrade the module

With Composer, give the new version: Composer does not go from a version 0.1 to a version 0.2 with `composer update`.

```bash
composer require --working-dir=lizmap/my-packages "lizmap/lizmap-roadnetwork-module:^0.2"
```

Without Composer, replace the folder `lizmap/lizmap-modules/roadnetwork` by the one of the new version.

Then run the installer and empty the cache, from the folder of Lizmap Web Client:

```bash
php lizmap/install/installer.php
./lizmap/install/clean_vartmp.sh
./lizmap/install/set_rights.sh
```

!!! warning
    The map pages may return an error until the installer is run and the cache is empty.

With the Docker image of Lizmap Web Client, restart the container: it runs these commands.

After the upgrade from a version 0.1:

* remove the actions of the plugin from the file `.qgs.action` of the projects, or delete the file if it has no other action:
  `get_references_from_point`, `get_road_point_from_reference`, `get_road_substring_from_references`,
  `get_edge_start_or_end_tip_from_references`, `split_line_by_point` and `merge_selected_lines`,
* delete the functions `lizmap_get_data` and `query_to_geojson` from the database, only if no other Lizmap action uses them,
* check that the tables of the lines to split and merge are in the
  [managed objects layer](../user-guide/managed-objects.md#the-managed-objects-layer).

### 2. Publish the layers

In the QGIS project:

* add the `road_graph.edges` layer. The module runs its queries in the database of this layer.
* add the `road_graph.roads` layer and publish it as **WFS**
  (*Project properties* > *QGIS Server* > *WFS capabilities*).
  The module uses it to fill the list of roads. The layer must have
  the fields `id`, `road_code` and a field to sort the roads, `road_order` by default.
* for the split and merge tools, add the line layers of the managed objects that the users can edit.

### 3. Configure the module

The module is configured with variables of the QGIS project (*Project properties* > *Variables*).
It is used only for the projects with the variable `road_network_edges_layer_id`.

The algorithm [Configure the project for Lizmap](../user-guide/processing.md#configure-the-project-for-lizmap)
sets all these variables in the current project, and publishes the roads layer in WFS.
The administration project created by the plugin already has the variable `road_network_edges_layer_id`.

| Variable | Default value | Description |
|----------|---------------|-------------|
| `road_network_edges_layer_id` | | **Required.** QGIS ID of the `edges` layer |
| `road_network_roads_layer_name` | `roads` | Name of the `roads` layer, published in WFS |
| `road_network_roads_order_field` | `road_order` | Field used to sort the list of roads |
| `road_network_min_scale` | `50000` | Smallest scale denominator for the click and hover tools |
| `road_network_zoom_scale` | `2500` | Scale denominator used to zoom on the point found from the references: the closest scale of the map is used |
| `road_network_split_rights` | `createFeature,modifyGeometry` | Editing rights needed on a line layer to display the split button |
| `road_network_merge_rights` | `createFeature,modifyGeometry` | Editing rights needed on a line layer to display the merge button. Add `deleteFeature` to also require the right to delete features |

The editing rights are the capabilities of the layer in the Lizmap editing configuration,
separated by commas: `createFeature` (create features), `modifyAttribute` (modify the attributes),
`modifyGeometry` (modify the geometry) and `deleteFeature` (delete features).

An invalid value is replaced by the default value, with a warning in the Lizmap admin log.

### Migration from the JavaScript script

Before the module, the tools were given by a JavaScript script, copied with its CSS and CSV files
in the `media/js/` folder of the Lizmap repository. To use the module instead:

1. install the module and give the right to the users,
2. create the project variables from the constants of the `CONFIGURATION` section of the script:
   `ROAD_EDGES_LAYER_ID` becomes `road_network_edges_layer_id`, `ROAD_MIN_SCALE` becomes `road_network_min_scale`, etc.
   The editing rights are separated by commas, for example `createFeature,modifyGeometry`,
3. delete the files `road_network.js`, `road_network.css` and `road_network.csv` from the `media/js/` folder:
   otherwise, the tools may be started twice.

## Troubleshooting

If the **Graphe routier** panel is not displayed in the map, the module has not loaded the tools for this project.
Look for the text `roadNetworkConfig` in the source of the map page: if it is missing, check the following points.

These causes give **no message**:

* the module is not activated: run the command `configurator.php`, see [Install the module](#1-install-the-module),
* the user does not have the right **Use the road network tools in the map**: add the user to the group
  **Road network Lizmap**, then log in again,
* the variable `road_network_edges_layer_id` is not a variable of the **project**
  (*Project properties* > *Variables*).

The other causes are written in the **Lizmap admin log**, with the text `roadnetwork module`:

* the layer of the variable `road_network_edges_layer_id` does not exist in the project,
  for example after the project has been created again with other layer IDs,
* the `edges` layer is not a PostgreSQL layer, or its database cannot be queried from Lizmap Web Client,
* functions of the plugin are missing in the schema `road_graph` of this database:
  [upgrade the database structure](../user-guide/processing.md#upgrade-database-structure).

## Translations

The texts of the tools are in the module, in English and in French, and they are displayed
in the language of the user interface of Lizmap.

The detail of an error returned by the database, for example when a line cannot be split, is not translated.

## Limitations

* The module supports Lizmap Web Client 3.9 and 3.10.
* The tools only support **point** and **line** layers.
* The start and end references of a line must be on the same road.
* The split and merge tools are not available for the `edges` layer.
