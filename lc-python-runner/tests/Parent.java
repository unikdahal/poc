class Parent {
    public static void main(String[] args) throws Exception {
        Process p = new ProcessBuilder(args).inheritIO().start();
        System.exit(p.waitFor());
    }
}
