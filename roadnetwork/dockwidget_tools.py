from functools import partial

from psycopg2 import connect
from psycopg2 import sql as pg_sql
from qgis.core import (
    Qgis,
    QgsExpressionContextUtils,
    QgsGeometry,
    QgsProject,
)
from qgis.gui import QgsDockWidget, QgsFilterLineEdit
from qgis.PyQt import QtWidgets
from qgis.PyQt.QtCore import (
    QRegularExpression,
    pyqtSignal,
)
from qgis.PyQt.QtGui import (
    QColor,
    QRegularExpressionValidator,
)

from .plugin_tools.i18n import tr
from .plugin_tools.resources import (
    load_ui,
)
from .processing.tools import (
    fetch_data_from_sql_query,
    get_connection_name,
    get_postgis_connection_list,
    get_postgis_connection_uri_from_name,
    scope_variable,
)

FORM_CLASS = load_ui("dockwidget_tools.ui")


class ToolsDockWidget(QgsDockWidget, QtWidgets.QDockWidget, FORM_CLASS):  # type: ignore [misc, valid-type]
    closingPlugin = pyqtSignal()

    def __init__(self, iface, parent=None):
        """Constructor."""
        super(ToolsDockWidget, self).__init__(parent)

        self.iface = iface
        self.setupUi(self)

        # Connect on project load or new
        self.project = QgsProject.instance()

        # Restrict input values
        self.marker.setValidator(QRegularExpressionValidator(QRegularExpression(r"^\d+$")))
        self.abscissa.setValidator(QRegularExpressionValidator(QRegularExpression(r"^\d+(\.\d+)?$")))
        self.offset.setValidator(QRegularExpressionValidator(QRegularExpression(r"^\d+(\.\d+)?$")))
        self.side.setValidator(QRegularExpressionValidator(QRegularExpression(r"^(left|right)$")))
        self.marker_sandbox.setValidator(QRegularExpressionValidator(QRegularExpression(r"^\d+$")))
        self.abscissa_sandbox.setValidator(QRegularExpressionValidator(QRegularExpression(r"^\d+(\.\d+)?$")))
        self.offset_sandbox.setValidator(QRegularExpressionValidator(QRegularExpression(r"^\d+(\.\d+)?$")))
        self.side_sandbox.setValidator(QRegularExpressionValidator(QRegularExpression(r"^(left|right)$")))

        # Signals/Slots

        # Find point based on given references
        find_buttons = {
            "road_graph": self.button_find_point_from_references,
            "road_graph_editing": self.button_find_point_from_references_sandbox,
        }
        form_fields = (
            "road_code",
            "marker",
            "abscissa",
            "offset",
            "side",
            "cumulative",
        )
        for schema, button in find_buttons.items():
            slot = partial(self.find_point_from_references, schema)
            # Click on the find button
            button.clicked.connect(slot)

            # Press return on any form key
            suffix = "" if schema == "road_graph" else "_sandbox"
            for key in form_fields:
                input = self.findChild(QgsFilterLineEdit, f"{key}{suffix}")
                if input:
                    input.returnPressed.connect(button.click)

        # Connect on project load or new
        self.project = QgsProject.instance()
        self.iface.projectRead.connect(self.on_project_read)
        self.iface.newProjectCreated.connect(self.on_project_read)

    def on_project_read(self):
        """
        Synchronize the project variable road_network_listen_move_event with the checkbox
        """
        listen_move_event = QgsExpressionContextUtils.projectScope(self.project).variable(
            "road_network_listen_move_event"
        )
        self.cb_listen_move_event.setChecked(listen_move_event == "yes")

    def find_point_from_references(self, schema: str = "road_graph") -> str | None:
        """Get WKT geometry returned by the given references."""
        suffix = "" if schema == "road_graph" else "_sandbox"
        # Get input values
        # road_code
        item = self.findChild(QgsFilterLineEdit, "road_code" + suffix)
        road_code = "D1"
        if item and item.value():
            road_code = item.value()
        else:
            item.setValue(str(road_code))
        # marker
        item = self.findChild(QgsFilterLineEdit, "marker" + suffix)
        marker = "0"
        if item and item.value():
            marker = item.value()
        else:
            item.setValue(str(marker))
        # abscissa
        item = self.findChild(QgsFilterLineEdit, "abscissa" + suffix)
        abscissa = "0.0"
        if item and item.value():
            abscissa = item.value()
        else:
            item.setValue(str(abscissa))
        # offset
        item = self.findChild(QgsFilterLineEdit, "offset" + suffix)
        offset = "0.0"
        if item and item.value():
            offset = item.value()
        else:
            item.setValue(str(offset))
        # side
        item = self.findChild(QgsFilterLineEdit, "side" + suffix)
        side = "right"
        if item and item.value():
            side = item.value()
        else:
            item.setValue(str(side))

        # Query the database

        project = QgsProject.instance()
        connection_name = get_connection_name(project)

        uri = get_postgis_connection_uri_from_name(connection_name)
        if uri is None:
            return None
        pg_conn = connect(uri.connectionInfo())
        sql = (
            pg_sql.SQL("""
            WITH get AS (
                SELECT {schema}.get_road_point_from_reference(
                    {road_code},
                    {marker},
                    {abscissa},
                    {offset},
                    {side}
                )::json AS references
            )
            SELECT
                CASE
                    WHEN g.references->'geom' IS NOT NULL
                        THEN ST_AsText(
                            (g.references->>'geom')::geometry
                        )
                    ELSE 'notfound'::text
                END AS point
            FROM get AS g
        """)
            .format(
                schema=pg_sql.Identifier(schema),
                road_code=pg_sql.Literal(str(road_code)),
                marker=pg_sql.Literal(int(marker) if marker else 0),
                abscissa=pg_sql.Literal(float(abscissa) if abscissa else 0.0),
                offset=pg_sql.Literal(float(offset) if offset else 0.0),
                side=pg_sql.Literal(str(side)),
            )
            .as_string(pg_conn)
        )
        pg_conn.close()
        # print(sql)

        get_data = scope_variable(QgsExpressionContextUtils.globalScope(), "roadnetwork_get_database_data")
        point = None
        if get_data == "yes" and connection_name in get_postgis_connection_list():
            result, _ = fetch_data_from_sql_query(connection_name, sql)
            if result:
                for a in result:
                    wkt = str(a[0])
                    if wkt and wkt.startswith("POINT"):
                        point = wkt
                    break

        # Return if no point has been found
        if not point:
            self.iface.messageBar().pushMessage(
                "RoadNetwork", tr("No point found for the given references"), Qgis.MessageLevel.Critical, 2
            )
            return None

        # Create geometry from given point
        geometry = QgsGeometry.fromWkt(point)
        if not geometry:
            return None

        # Flash point
        canvas = self.iface.mapCanvas()
        canvas.flashGeometries(
            [geometry], QgsProject.instance().crs(), QColor(255, 0, 0, 255), QColor(50, 0, 200, 200), 10, 500
        )

        # Center map
        canvas.setExtent(geometry.boundingBox())
        canvas.refresh()

        return point

    def closeEvent(self, event):
        self.closingPlugin.emit()
        event.accept()
