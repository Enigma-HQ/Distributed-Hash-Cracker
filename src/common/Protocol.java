package common;

/* Networkingg Protocol */

public class Protocol {
    public static final String REGISTER = "REGISTER";       /* Register a Worker */
    public static final String CHUNK = "CHUNK";             /* Assign a Chunk */
    public static final String DONE = "DONE";               /* Chunk Processed */
    public static final String FOUND = "FOUND";             /* Hash is Found */
    public static final String ABORT = "ABORT";             /* Abort all operations */
    public static final String HEARTBEAT = "HEARTBEAT";     /* Heartbeat Signal */
}