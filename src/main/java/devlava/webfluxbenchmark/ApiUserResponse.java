package devlava.webfluxbenchmark;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.Data;

@Data
@JsonIgnoreProperties(ignoreUnknown = true)
public class ApiUserResponse {
    private Long id;
    private String name;
    private String username;
    private String email;
    private String phone;
    private String website;
}
