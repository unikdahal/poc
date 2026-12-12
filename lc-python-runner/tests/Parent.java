class Parent {
    public static void main(String[] args) throws Exception {
        ProcessBuilder builder = new ProcessBuilder(args).inheritIO();
        builder.environment().put("LC_OWNER_PID", ProcessHandle.current().pid() + "");
        Process p = builder.start();
        System.exit(p.waitFor());
    }
}
