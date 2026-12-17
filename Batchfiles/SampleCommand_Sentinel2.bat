Echo off

REM Configure paths for Python, OptimizeRasters, and the output directory

set Python="C:\ArcGIS\bin\Python\envs\arcgispro-py3\python.exe"
set OptimizeRasterPath="C:\Image_Mgmt_Workflows\OptimizeRasters"
set Output="C:\temp\sentinel2"

Echo - Sample batch file to call OptimizeRasters and create a Caching MRF file for a Sentinel2 scene stored on S3

%Python% %OptimizeRasterPath%\OptimizeRasters.py -config=%OptimizeRasterPath%\Templates\Sentinel2_RasterProxy.xml -input=sentinel-2-c1-l2a/10/S/EJ/2026/10/S2C_T10SEJ_20261030T190033_L2A -clouddownload=true -inputbucket=e84-earth-search-sentinel-data  -clouddownloadtype=amazon -output=%Output%

pause

REM Sample including writing cache to a special caching directory

REM %Python% %OptimizeRasterPath%\OptimizeRasters.py -config=%OptimizeRasterPath%\Templates\Sentinel2_RasterProxy.xml -input=sentinel-2-c1-l2a/10/S/EJ/2026/10/S2C_T10SEJ_20261030T190033_L2A -cache=c:\MRFCache\sentinel-2-c1-l2a/10/S/EJ/2026/10/S2C_T10SEJ_20261030T190033_L2A -output=%Output% -clouddownload=true -inputbucket=e84-earth-search-sentinel-data  -clouddownloadtype=amazon 



