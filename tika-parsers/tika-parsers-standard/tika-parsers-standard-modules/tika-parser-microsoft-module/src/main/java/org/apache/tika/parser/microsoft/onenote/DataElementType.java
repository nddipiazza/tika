package org.apache.tika.parser.microsoft.onenote;

public enum DataElementType {
    /**
     * section 2.2.1.12.2
     */
    STORAGE_INDEX (0x01),
    /**
     * section 2.2.1.12.3
     */
    STORAGE_MANIFEST (0x02),
    /**
     * section 2.2.1.12.4
     */
    CELL_MANIFEST (0x03),
    /**
     * section 2.2.1.12.5
     */
    REVISION_MANIFEST (0x04),
    /**
     * section 2.2.1.12.6
     */
    OBJECT_GROUP (0x05),
    /**
     * section 2.2.1.12.7
     */
    DATA_ELEMENT_FRAGMENT (0x06),
    /**
     * section 2.2.1.12.8
     */
    OBJECT_DATA_BLOB (0x0A);

    final int typeValue;
    DataElementType(int typeValue) {
        this.typeValue = typeValue;
    }
    public static DataElementType of(int type) {
        for (DataElementType t : DataElementType.values()) {
            if (t.typeValue == type) {
                return t;
            }
        }
        return null;
    }
}
