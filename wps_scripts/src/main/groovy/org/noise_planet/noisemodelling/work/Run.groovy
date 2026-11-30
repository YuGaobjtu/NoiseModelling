package org.noise_planet.noisemodelling.work

import org.h2.Driver
import org.h2gis.functions.factory.H2GISFunctions
import org.noise_planet.noisemodelling.wps.Acoustic_Tools.DynamicIndicators
import org.noise_planet.noisemodelling.wps.Database_Manager.Add_Primary_Key
import org.noise_planet.noisemodelling.wps.Dynamic.Flow_2_Noisy_Vehicles
import org.noise_planet.noisemodelling.wps.Dynamic.Noise_From_Attenuation_Matrix
import org.noise_planet.noisemodelling.wps.Geometric_Tools.Set_Height
import org.noise_planet.noisemodelling.wps.Import_and_Export.Export_Table
import org.noise_planet.noisemodelling.wps.Import_and_Export.Import_Asc_File
import org.noise_planet.noisemodelling.wps.Import_and_Export.Import_File
import org.noise_planet.noisemodelling.wps.NoiseModelling.Noise_level_from_source

import java.nio.file.Files
import java.nio.file.Paths
import java.sql.Connection
import java.sql.DriverManager
import java.time.LocalDateTime
import java.time.LocalTime
import java.time.format.DateTimeFormatter
import java.time.temporal.ChronoUnit

class Run {

    static final String DB_PATH = "/home/gao/noise_modeling_database"
    static final String DATA_FOLDER = "/home/gao/Downloads/Noise/Paris/data"
    static final String OUTPUT_FOLDER = "/home/gao/Downloads/Noise/Paris"

    public static void main(String[] args) {
        RunParis("/home/gao/Downloads/Noise/Paris/3_18/Roads", "output_poisson_5X", "2025_03_17_22_57", "2025_03_18_22_54")
        //Backgroundnoise("/home/gao/Downloads/Noise/Paris/data/Roads_hourly_20250318", "output_background_5X")
    }


    static Connection openConnection() {
        Driver.load()
        Connection connection = DriverManager.getConnection("jdbc:h2:" + DB_PATH + ";AUTO_SERVER=TRUE", "", "")
        H2GISFunctions.load(connection)
        return connection
    }

    static void importScene(Connection connection, String receiversFile) {
        new Import_File().exec(connection,
                ["pathFile" : DATA_FOLDER + "/building.shp",
                 "inputSRID": "2154",
                 "tableName": "BUILDINGS"])

        new Import_Asc_File().exec(connection,
                ["pathFile" : DATA_FOLDER + "/paris_dem.asc",
                 "inputSRID": "2154"])

        new Import_File().exec(connection,
                ["pathFile" : DATA_FOLDER + "/" + receiversFile,
                 "inputSRID": "2154",
                 "tableName": "RECEIVERS"])

        new Set_Height().exec(connection,
                ["tableName": "RECEIVERS",
                 "height"   : 4])
    }

    /**
     * Road traffic every 3 minutes (Road_yyyy_MM_dd_HH_mm.shp), 180 s per file, receivers of Receivers.shp at 4 m.
     */
    static void RunParis(String roadsFolder, String outfolder, String start_input, String end_input) {
        Connection connection = openConnection()
        importScene(connection, "Receivers.shp")
        connection.close()

        DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy_MM_dd_HH_mm")
        LocalDateTime start = LocalDateTime.parse(start_input, formatter)
        LocalDateTime end = LocalDateTime.parse(end_input, formatter)

        while (!start.isAfter(end)) {
            String roadName = "Road_" + start.format(formatter)
            String shpPath = roadsFolder + "/" + roadName + ".shp"
            if (Files.exists(Paths.get(shpPath))) {
                RunDynamicFlow(outfolder, roadsFolder, roadName, "Poisson", 5, 180, "0")
            } else {
                System.out.println("Shapefile not found, skipped: " + shpPath)
            }
            start = start.plus(3, ChronoUnit.MINUTES)
        }
    }

    /**
     * Background road traffic every hour (Roads_updated_slope_20250318_HHh.shp), 3600 s per file,
     * receivers of Receivers_selected.shp at 4 m.
     */
    static void Backgroundnoise(String roadsFolder, String outfolder) {
        Connection connection = openConnection()
        importScene(connection, "Receivers_selected.shp")
        connection.close()

        for (int hour = 0; hour < 24; hour++) {
            String roadName = String.format("Roads_updated_slope_20250318_%02dh", hour)
            String shpPath = roadsFolder + "/" + roadName + ".shp"
            if (Files.exists(Paths.get(shpPath))) {
                System.out.println("Running hour " + hour + " : " + shpPath)
                RunDynamicFlow(outfolder, roadsFolder, roadName, "Poisson", 20, 3600, "0")
            } else {
                System.out.println("Shapefile not found, skipped: " + shpPath)
            }
        }
    }

    /**
     * One road file: vehicles (Poisson) -> attenuation matrix -> noise level time series at the receivers,
     * exported to OUTPUT_FOLDER/folder/File_name_method_duration_LDAY_GEOM_name.csv
     */
    static void RunDynamicFlow(String folder, String roadsFolder, String File_name, String method, int grid, int duration, String name) {
        Connection connection = openConnection()

        new Import_File().exec(connection,
                ["pathFile" : roadsFolder + "/" + File_name + ".shp",
                 "inputSRID": "2154",
                 "tableName": "ROADS"])

        new Add_Primary_Key().exec(connection,
                ["pkName"   : "PK",
                 "tableName": "ROADS"])

        System.out.println("Start Flow_2_Noisy_Vehicles! Current time: " + LocalTime.now())
        new Flow_2_Noisy_Vehicles().exec(connection,
                ["tableRoads": "ROADS",
                 "method"    : method,
                 "timestep"  : 1,
                 "gridStep"  : grid,
                 "duration"  : duration])

        System.out.println("Start Noise_level_from_source! Current time: " + LocalTime.now())
        new Noise_level_from_source().exec(connection,
                ["tableBuilding"     : "BUILDINGS",
                 "tableSources"      : "SOURCES_0DB",
                 "tableReceivers"    : "RECEIVERS",
                 "tableDEM"          : "DEM",
                 "confReflOrder"     : 1,
                 "confMaxReflDist"   : 1000,
                 "confMaxSrcDist"    : 1000,
                 "confDiffHorizontal": true,
                 "confDiffVertical"  : true,
                 "confExportSourceId": true,
                 "confSkipLday"      : true,
                 "confSkipLevening"  : true,
                 "confSkipLnight"    : true,
                 "confSkipLden"      : true,
                 "confHumidity"      : 55,
                 "confTemperature"   : 8])

        System.out.println("Start Noise_From_Attenuation_Matrix! Current time: " + LocalTime.now())
        new Noise_From_Attenuation_Matrix().exec(connection,
                ["lwTable"         : "LW_DYNAMIC_GEOM",
                 "attenuationTable": "LDAY_GEOM",
                 "outputTable"     : "LT_GEOM"])
        System.out.println("End Noise_From_Attenuation_Matrix! Current time: " + LocalTime.now())

        new File(OUTPUT_FOLDER + "/" + folder).mkdirs()
        new Export_Table().exec(connection,
                ["exportPath"   : String.format('%s/%s/%s_%s_%s_LDAY_GEOM_%s.csv', OUTPUT_FOLDER, folder, File_name, method, duration, name),
                 "tableToExport": "LT_GEOM"])

        new DynamicIndicators().exec(connection,
                ["tableName" : "LT_GEOM",
                 "columnName": "LEQA"])

        connection.close()
    }
}
