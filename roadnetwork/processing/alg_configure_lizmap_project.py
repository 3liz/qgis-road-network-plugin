from qgis.core import (
    QgsField,
    QgsProcessing,
    QgsProcessingException,
    QgsProcessingOutputNumber,
    QgsProcessingOutputString,
    QgsProcessingParameterEnum,
    QgsProcessingParameterField,
    QgsProcessingParameterNumber,
    QgsProcessingParameterVectorLayer,
    QgsProject,
    QgsVectorLayer,
)
from qgis.PyQt.QtCore import QMetaType

from ..plugin_tools.i18n import tr
from ..plugin_tools.resources import plugin_name_normalized
from .base_algorithm import BaseProcessingAlgorithm

# Editing capabilities of a layer in the Lizmap editing configuration
EDITING_RIGHTS = ("createFeature", "modifyAttribute", "modifyGeometry", "deleteFeature")
# Default editing rights needed to display the split and merge buttons, indexes in EDITING_RIGHTS
DEFAULT_RIGHTS = [0, 2]
# Virtual field added to the roads layer to sort the list of roads: the shortest codes first
ORDER_FIELD = "road_order"
ORDER_EXPRESSION = (
    "-- Order used for autocompletion in Lizmap form\n"
    "-- Roads with shorter codes must be displayed before more complex ones\n"
    'length("road_code")'
)


def wfs_type_name(layer: QgsVectorLayer) -> str:
    """Get the name of a layer in the WFS requests: its short name, or its name.

    :param layer: The layer
    :return: The name of the layer in the WFS requests
    """
    return layer.serverProperties().shortName() or layer.name()


def publish_in_wfs(project: QgsProject, layer: QgsVectorLayer) -> bool:
    """Publish a layer in WFS, if it is not published yet.

    :param project: The project
    :param layer: The layer
    :return: True if the layer has been published, False if it was already published
    """
    wfs_layers, _ = project.readListEntry("WFSLayers", "/")
    if layer.id() in wfs_layers:
        return False
    project.writeEntry("WFSLayers", "/", [*wfs_layers, layer.id()])
    project.writeEntry("WFSLayersPrecision", "/" + layer.id(), 8)
    return True


class ConfigureLizmapProject(BaseProcessingAlgorithm):
    EDGES_LAYER = "EDGES_LAYER"
    ROADS_LAYER = "ROADS_LAYER"
    ORDER_FIELD = "ORDER_FIELD"
    MIN_SCALE = "MIN_SCALE"
    ZOOM_SCALE = "ZOOM_SCALE"
    SPLIT_RIGHTS = "SPLIT_RIGHTS"
    MERGE_RIGHTS = "MERGE_RIGHTS"

    OUTPUT_STATUS = "OUTPUT_STATUS"
    OUTPUT_STRING = "OUTPUT_STRING"

    def name(self):
        return "configure_lizmap_project"

    def displayName(self):
        return tr("Configure the project for Lizmap")

    def group(self):
        return tr("Configuration")

    def groupId(self):
        return f"{plugin_name_normalized()}_configuration"

    def shortHelpString(self):
        return tr(
            "This algorithm configures the current QGIS project, to publish it with Lizmap Web Client "
            "and its module lizmap-roadnetwork-module, which adds the road network tools in the map: "
            "references of a point, zoom on references, creation of geometries from references, "
            "split and merge of lines."
            "\n"
            "\n"
            "It sets the project variables read by the module (road_network_*), "
            "and publishes the roads layer in WFS, needed for the list of roads. "
            "If no field is given to sort the roads, the virtual field road_order "
            "is added to the roads layer if needed, to display the shortest codes first."
            "\n"
            "\n"
            "The version 0.2 of the module, or a later one, is needed. "
            "The split and merge are available for the line layers of the managed objects, "
            "editable in Lizmap: see the documentation of the plugin, page Lizmap Web Client."
            "\n"
            "\n"
            "Save the project, then publish it with the Lizmap plugin."
        )

    def initAlgorithm(self, config):
        # Layers of the road graph
        param = QgsProcessingParameterVectorLayer(
            self.EDGES_LAYER,
            tr("Edges layer"),
            [QgsProcessing.SourceType.TypeVectorLine],
            defaultValue="edges",
        )
        param.setHelp(tr("The layer of the table road_graph.edges, whose database is used by the module."))
        self.addParameter(param)

        param = QgsProcessingParameterVectorLayer(
            self.ROADS_LAYER,
            tr("Roads layer"),
            [QgsProcessing.SourceType.TypeVector],
            defaultValue="roads",
        )
        param.setHelp(tr("The layer of the table road_graph.roads, used to fill the list of roads."))
        self.addParameter(param)

        param = QgsProcessingParameterField(
            self.ORDER_FIELD,
            tr("Field used to sort the list of roads"),
            parentLayerParameterName=self.ROADS_LAYER,
            optional=True,
        )
        param.setHelp(
            tr(
                "If empty, the virtual field road_order, the length of the road code, "
                "is used and added if needed."
            )
        )
        self.addParameter(param)

        # Scales of the tools
        param = QgsProcessingParameterNumber(
            self.MIN_SCALE,
            tr("Smallest scale of the click and hover tools (denominator)"),
            QgsProcessingParameterNumber.Type.Integer,
            defaultValue=50000,
            minValue=1,
        )
        self.addParameter(param)

        param = QgsProcessingParameterNumber(
            self.ZOOM_SCALE,
            tr("Scale of the zoom on the references (denominator)"),
            QgsProcessingParameterNumber.Type.Integer,
            defaultValue=2500,
            minValue=1,
        )
        param.setHelp(tr("The closest scale of the map is used."))
        self.addParameter(param)

        # Editing rights needed for the split and merge buttons
        for name, label in (
            (self.SPLIT_RIGHTS, tr("Editing rights needed to split a line")),
            (self.MERGE_RIGHTS, tr("Editing rights needed to merge two lines")),
        ):
            param = QgsProcessingParameterEnum(
                name,
                label,
                options=list(EDITING_RIGHTS),
                allowMultiple=True,
                defaultValue=DEFAULT_RIGHTS,
            )
            param.setHelp(tr("Capabilities of the line layer in the Lizmap editing configuration."))
            self.addParameter(param)

        # OUTPUTS
        self.addOutput(QgsProcessingOutputNumber(self.OUTPUT_STATUS, tr("Output status")))
        self.addOutput(QgsProcessingOutputString(self.OUTPUT_STRING, tr("Output message")))

    def processAlgorithm(self, parameters, context, feedback):
        project = context.project()
        edges_layer = self.parameterAsVectorLayer(parameters, self.EDGES_LAYER, context)
        roads_layer = self.parameterAsVectorLayer(parameters, self.ROADS_LAYER, context)
        if edges_layer is None or roads_layer is None:
            raise QgsProcessingException(tr("The edges and roads layers are required"))

        # Field used to sort the roads: the given one, or the virtual field road_order, added if needed
        order_field = self.parameterAsString(parameters, self.ORDER_FIELD, context)
        if not order_field:
            order_field = ORDER_FIELD
            if roads_layer.fields().indexOf(ORDER_FIELD) < 0:
                roads_layer.addExpressionField(ORDER_EXPRESSION, QgsField(ORDER_FIELD, QMetaType.Type.Int))
                feedback.pushInfo(tr("Virtual field {} added to the roads layer").format(ORDER_FIELD))

        # Editing rights, as comma separated values
        rights = {}
        for name in (self.SPLIT_RIGHTS, self.MERGE_RIGHTS):
            indexes = self.parameterAsEnums(parameters, name, context)
            if not indexes:
                raise QgsProcessingException(tr("At least one editing right is required"))
            rights[name] = ",".join(EDITING_RIGHTS[index] for index in sorted(indexes))

        # Project variables read by the module
        values = {
            "road_network_edges_layer_id": edges_layer.id(),
            "road_network_roads_layer_name": wfs_type_name(roads_layer),
            "road_network_roads_order_field": order_field,
            "road_network_min_scale": str(self.parameterAsInt(parameters, self.MIN_SCALE, context)),
            "road_network_zoom_scale": str(self.parameterAsInt(parameters, self.ZOOM_SCALE, context)),
            "road_network_split_rights": rights[self.SPLIT_RIGHTS],
            "road_network_merge_rights": rights[self.MERGE_RIGHTS],
        }
        variables = project.customVariables()
        variables.update(values)
        project.setCustomVariables(variables)
        for key, value in values.items():
            feedback.pushInfo(f"{key} = {value}")

        # The list of roads is read with WFS
        if publish_in_wfs(project, roads_layer):
            feedback.pushInfo(tr("The roads layer is published in WFS"))

        msg = tr("The project is configured for Lizmap: save it, then publish it with the Lizmap plugin")
        feedback.pushInfo(msg)
        return {self.OUTPUT_STATUS: 1, self.OUTPUT_STRING: msg}
