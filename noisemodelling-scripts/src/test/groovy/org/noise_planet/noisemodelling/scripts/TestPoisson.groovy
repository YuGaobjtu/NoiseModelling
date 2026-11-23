/**
 * NoiseModelling is an open-source tool designed to produce environmental noise maps on very large urban areas. It can be used as a Java library or be controlled through a user friendly web interface.
 *
 * This version is developed by the DECIDE team from the Lab-STICC (CNRS) and by the Mixt Research Unit in Environmental Acoustics (Université Gustave Eiffel).
 * <http://noise-planet.org/noisemodelling.html>
 *
 * NoiseModelling is distributed under GPL 3 license. You can read a copy of this License in the file LICENCE provided with this software.
 *
 * Contact: contact@noise-planet.org
 *
 */
package org.noise_planet.noisemodelling.scripts

import org.h2gis.utilities.JDBCUtilities
import org.junit.jupiter.api.Test
import org.noise_planet.noisemodelling.jdbc.NoiseMapDatabaseParameters
import org.noise_planet.noisemodelling.scripts.Acoustic_Tools.DynamicIndicators
import org.noise_planet.noisemodelling.scripts.Database_Manager.Add_Primary_Key
import org.noise_planet.noisemodelling.scripts.Dynamic.Flow_2_Noisy_Vehicles
import org.noise_planet.noisemodelling.scripts.Dynamic.Noise_From_Attenuation_Matrix
import org.noise_planet.noisemodelling.scripts.Geometric_Tools.Set_Height
import org.noise_planet.noisemodelling.scripts.Import_and_Export.Import_File
import org.noise_planet.noisemodelling.scripts.NoiseModelling.Noise_level_from_source

import static org.junit.jupiter.api.Assertions.assertTrue
import static org.junit.jupiter.api.Assumptions.assumeTrue

/**
 * Stockholm (Sodermalm) traffic flow experiment. It uses local data, the test is skipped when the data folder is not available.
 */
class TestPoisson extends JdbcTestCase {

    static final String DATA_FOLDER = "/home/gao/Downloads/Noise/SUMO/Files_for_Yu/Sodermalm"

    @Test
    void testDynamicFlowTutorial() {
        for (String path : [DATA_FOLDER + "/buildings_nm_ready.shp", DATA_FOLDER + "/Hornsgatan/synthetic_traffic_SUMO/syntatic/high/TIME_MEAN_single_test.shp", DATA_FOLDER + "/receivers_selected.shp"]) {
            assumeTrue(new File(path).exists(), "Local data not available: " + path)
        }

        // Import Buildings for your study area
        new Import_File().exec(connection,
                ["pathFile" :  DATA_FOLDER + "/buildings_nm_ready.shp",
                 "inputSRID": "32633",
                 "tableName": "buildings"])

        // Import the road network (with traffic flows)
        new Import_File().exec(connection,
                ["pathFile" : DATA_FOLDER + "/Hornsgatan/synthetic_traffic_SUMO/syntatic/high/TIME_MEAN_single_test.shp",
                 "inputSRID": "32633",
                 "tableName" : "ROADS"])

        // (optional) Add a primary key to the road network
        new Add_Primary_Key().exec(connection,
                ["pkName" :"PK",
                 "tableName": "ROADS"])

        // Import the receivers (or generate your set of receivers using Regular_Grid script for example)
        new Import_File().exec(connection,
                ["pathFile" : DATA_FOLDER + "/receivers_selected.shp",
                 "inputSRID": "32633",
                 "tableName": "receivers"])

        // Set a height to the receivers at 1.5 m
        new Set_Height().exec(connection,
                [ "tableName":"RECEIVERS",
                  "height": 1.5
                ])

        // From the network with traffic flow to individual trajectories with associated Lw using the Probabilistic method
        new Flow_2_Noisy_Vehicles().exec(connection,
                ["tableRoads": "ROADS",
                 "method": "PROBA",
                 "timestep": 1,
                 "gridStep" : 10,
                 "duration" : 60])

        // Compute the attenuation noise level from the network sources (SOURCES_GEOM) to the receivers
        new Noise_level_from_source().exec(connection,
                ["tableBuilding"   : "BUILDINGS",
                 "tableSources"   : "SOURCES_GEOM",
                 "tableReceivers": "RECEIVERS",
                 "maxError" : 0.0,
                 "confMaxSrcDist" : 150,
                 "confDiffHorizontal" : false,
                 "confExportSourceId": true
                ])

        // Compute the noise level from the moving vehicles to the receivers
        // the output table is called here LT_GEOM and contains the time series of the noise level at each receiver
        new Noise_From_Attenuation_Matrix().exec(connection,
                ["lwTable"   : "SOURCES_EMISSION",
                 "lwTable_sourceId": "IDSOURCE",
                 "attenuationTable"   : NoiseMapDatabaseParameters.DEFAULT_RECEIVERS_LEVEL_TABLE_NAME,
                 "outputTable"   : "LT_GEOM"
                ])

        // This step is optional, it compute the L10, L50 and L90 at each receiver from the table LT_GEOM
        new DynamicIndicators().exec(connection,
                ["tableName"   : "LT_GEOM",
                 "columnName"   : "LAEQ",
                 "outputTableName" : "INDICATORS"
                ])

        def columnNames = JDBCUtilities.getColumnNames(connection, "INDICATORS")
        assertTrue(columnNames.containsAll(Arrays.asList("L90", "L50", "L10")))
    }

}
