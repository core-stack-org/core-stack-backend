<?xml version="1.0" encoding="UTF-8"?>
<StyledLayerDescriptor xmlns="http://www.opengis.net/sld" xmlns:ogc="http://www.opengis.net/ogc" xmlns:xlink="http://www.w3.org/1999/xlink" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:schemaLocation="http://www.opengis.net/sld
http://schemas.opengis.net/sld/1.0.0/StyledLayerDescriptor.xsd" version="1.0.0">
  <NamedLayer>
    <Name>lulc_level_1_style</Name>
    <UserStyle>
      <Title>A raster style</Title>
      <FeatureTypeStyle>
        <Rule>
          <RasterSymbolizer>
            <ColorMap>
                <ColorMapEntry color="#000000" quantity="0.0" label="Background" opacity="0.0" />

                <!-- Built-up -->
                <ColorMapEntry color="#C94C4C" quantity="1.0" label="Built Up" opacity="1.0" />

                <!-- Water Classes -->
                <ColorMapEntry color="#74CCF4" quantity="2.0" label="Kharif Water" opacity="1.0" />
                <ColorMapEntry color="#1ca3ec" quantity="3.0" label="Kharif and Rabi Water" opacity="1.0" />
                <ColorMapEntry color="#0f5e9c" quantity="4.0" label="Kharif, Rabi and Zaid Water" opacity="1.0" />

                <!-- Trees / Forest -->
                <ColorMapEntry color="#1B5E20" quantity="6.0" label="Trees / Forests" opacity="1.0" />

                <!-- Barren -->
                <ColorMapEntry color="#A9A9A9" quantity="7.0" label="Barren Lands" opacity="1.0" />

                <!-- Cropping Classes -->
                <ColorMapEntry color="#F0F4A3" quantity="8.0" label="Single Kharif" opacity="1.0" />
                <ColorMapEntry color="#D6E96B" quantity="9.0" label="Single Non-Kharif" opacity="1.0" />
                <ColorMapEntry color="#B7D43A" quantity="10.0" label="Double Cropping" opacity="1.0" />
                <ColorMapEntry color="#7FAF2E" quantity="11.0" label="Triple Cropping" opacity="1.0" />

                <!-- Shrubs / Scrubs -->
                <ColorMapEntry color="#8C7A4F" quantity="12.0" label="Shrubs and Scrubs" opacity="1.0" />

                <!-- Plantation (treated as Trees / Forests) -->
                <ColorMapEntry color="#1B5E20" quantity="13.0" label="Trees / Forests" opacity="1.0" />
            </ColorMap>
            
          </RasterSymbolizer>
        </Rule>
      </FeatureTypeStyle>
    </UserStyle>
  </NamedLayer>
</StyledLayerDescriptor>
