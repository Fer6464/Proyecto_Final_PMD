module com.grupo11.proyecto_final_pmd {
    requires javafx.controls;
    requires javafx.fxml;

    opens com.grupo11.proyecto_final_pmd to javafx.fxml;
    exports com.grupo11.proyecto_final_pmd;
}
